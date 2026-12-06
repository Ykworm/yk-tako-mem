// 本文件：三级解析、写入校验、本地缓存与变更广播。
//
// 解析的顺序（doc/109 §5.7）在这里落成代码：
//
//	memory.extract 用户的抽取 → 组织的抽取 → 用户的 agent → 组织的 agent → 实例默认
//	agent          用户填的 → 组织的 ModelRef → 实例默认
//	embedding      用户填的 → 组织的 → 实例默认
//
// 缓存：本地一份，键「租户 + 用户 + 格」，兜底有效期 60 秒。
// 变更：写用户级一格 → 本进程立刻丢这一位用户的三格 → 向 Redis 频道发一条
// 「哪个租户的哪一位变了」（**密钥不进消息**）；组织配置改了 → 丢这个租户的全部并发一条。
package modelconfig

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"
)

// ChangeChannel 是变更广播的频道名。
const ChangeChannel = "tm:modelcfg:v1"

// cacheTTL 是本地缓存的兜底有效期。广播丢了最多旧这么久。
const cacheTTL = 60 * time.Second

// Options 是装配这个解析器要的东西。每一项都由宿主提供。
type Options struct {
	// DB 是用户级那张表的连接。
	DB *gorm.DB
	// Sealer 封存与解封密钥、算指纹。
	Sealer Sealer
	// Bus 是变更广播。没装就不广播（缓存靠 60 秒兜底）。
	Bus Bus
	// Org 读组织级的配置。
	Org OrgSource
	// Env 给一次解析提供底噪环境。
	Env EnvProvider
	// Local 是本地试解析。
	Local LocalResolver
	// Prober 是 embedding 维度实测。
	Prober Prober
	// Spaces 是索引空间钩子。
	Spaces SpaceEnsurer
	// Policy 是出站地址政策。
	Policy AddressPolicy
	// Lookup 把主机名解析成 IP。nil = 不查（生产由宿主给 net.DefaultResolver）。
	Lookup HostLookup
	// InstanceRef 是实例默认的模型引用（TAKO_MODEL）。
	InstanceRef string
	// InstanceEmbeddingEnabled 是 TAKO_MEMORY_VECTOR=on。off 时 embedding 没有实例默认。
	InstanceEmbeddingEnabled bool
	// Now 换掉时间源（测试用）。
	Now func() time.Time
}

// Resolver 是模型配置真源这一侧的入口。
type Resolver struct {
	opts Options
	now  func() time.Time

	mu    sync.Mutex
	cache map[string]cacheEntry

	subOnce sync.Once
	stopSub func()
}

type cacheEntry struct {
	eff     Effective
	expires time.Time
}

// NewResolver 造一个解析器。没给 Now 的用 time.Now。
func NewResolver(opts Options) *Resolver {
	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now() }
	}
	return &Resolver{opts: opts, now: now, cache: map[string]cacheEntry{}}
}

// Start 订阅变更广播。订阅失败只打日志——广播是尽力而为的，60 秒兜底会追上。
func (r *Resolver) Start(ctx context.Context) {
	if r == nil || r.opts.Bus == nil {
		return
	}
	r.subOnce.Do(func() {
		stop, err := r.opts.Bus.Subscribe(ctx, ChangeChannel, func(msg []byte) {
			r.onChange(msg)
		})
		if err != nil {
			log.Printf("modelconfig: 订阅变更频道失败: %v", err)
			return
		}
		r.stopSub = stop
	})
}

// Stop 停掉订阅。
func (r *Resolver) Stop() {
	if r == nil || r.stopSub == nil {
		return
	}
	r.stopSub()
	r.stopSub = nil
}

// onChange 处理一条广播。消息里只有租户与用户，**没有密钥**。
func (r *Resolver) onChange(msg []byte) {
	var change changeMsg
	if err := json.Unmarshal(msg, &change); err != nil || change.Tenant == "" {
		return
	}
	if change.User == "" {
		r.invalidateTenant(change.Tenant)
		return
	}
	r.invalidateUser(change.Tenant, change.User)
}

type changeMsg struct {
	Tenant string `json:"tenant"`
	User   string `json:"user"`
}

// SetProber 注入 embedding 维度实测口。
//
// 为什么是注入而不是构造参数：实测口的真身在 memory 包里，宿主（app）import memory，
// 而这个包不 import 宿主——所以宿主在装配完解析器之后把它递进来。
func (r *Resolver) SetProber(p Prober) {
	if r != nil {
		r.opts.Prober = p
	}
}

// BaseEnv 给一次解析提供底噪环境（平台环境 + 组织 Secrets）。
func (r *Resolver) BaseEnv(ctx context.Context, tenantID string, level Level) ([]string, error) {
	if r == nil || r.opts.Env == nil {
		return nil, ErrNotWired
	}
	return r.opts.Env.BaseEnv(ctx, tenantID, level)
}

// SlotEnvFor 按一次生效结果算出这一格的环境变量对与给解析器用的引用。
//
// 宿主建客户端时用它：引用决定「调哪家哪个模型」，环境变量对决定「拿哪把密钥、走哪个地址」。
func (r *Resolver) SlotEnvFor(ctx context.Context, tenantID, userID string, eff Effective) ([]string, string, error) {
	if r == nil {
		return nil, "", ErrNotWired
	}
	provider, _ := r.opts.Local.Provider(ctx, SlotProvider(eff.Record.Ref))
	in := SlotEnvInput{TenantID: tenantID, UserID: userID, Slot: eff.Via, Record: eff.Record, Provider: provider}
	pairs, err := BuildSlotEnv(in)
	if err != nil {
		return nil, "", err
	}
	return pairs, SlotRef(in), nil
}

// ===== 读 =====

// SlotView 是一格的视图。密钥永不回显，只回指纹。
type SlotView struct {
	Ref       string
	BaseURL   string
	Protocol  string
	KeyFP     string
	UpdatedAt time.Time
}

// UserSlot 只看用户自己填的这一格。给 run 的八处调用点用：
// 它们本来就现读租户配置，这里只叠一层「用户自己填了吗」。
// 没填 → found=false，调用方走今天的路，一个字节不变。
//
// 这里**不做跨格回退**：五跳只在 Effective 里，免得用户只填了 agent 时越过组织配的抽取格。
func (r *Resolver) UserSlot(ctx context.Context, tenantID, userID string, slot SlotName) (Slot, bool, error) {
	if r == nil {
		return Slot{}, false, ErrNotWired
	}
	row, err := r.loadRow(ctx, tenantID, userID, slot)
	if err != nil {
		return Slot{}, false, err
	}
	if row == nil {
		return Slot{}, false, nil
	}
	rec, err := r.rowToSlot(row)
	if err != nil {
		return Slot{}, false, err
	}
	return rec, true, nil
}

// ListUserSlots 读用户自己的三格。没填的格不在返回的 map 里（调用方补 null）。
func (r *Resolver) ListUserSlots(ctx context.Context, tenantID, userID string) (map[SlotName]SlotView, error) {
	if r == nil {
		return nil, ErrNotWired
	}
	var rows []ModelSlotSetting
	if err := r.opts.DB.WithContext(ctx).
		Where("tenant_id = ? AND user_id = ?", tenantID, userID).
		Find(&rows).Error; err != nil {
		return nil, err
	}
	out := map[SlotName]SlotView{}
	for i := range rows {
		slot, ok := ParseSlotName(rows[i].Slot)
		if !ok {
			continue
		}
		out[slot] = SlotView{
			Ref:       rows[i].Ref,
			BaseURL:   rows[i].BaseURL,
			Protocol:  rows[i].Protocol,
			KeyFP:     rows[i].KeyFP,
			UpdatedAt: rows[i].UpdatedAt.UTC(),
		}
	}
	return out, nil
}

// View 读用户自己某一格的视图。没填时 found=false。
func (r *Resolver) View(ctx context.Context, tenantID, userID string, slot SlotName) (SlotView, bool, error) {
	if r == nil {
		return SlotView{}, false, ErrNotWired
	}
	row, err := r.loadRow(ctx, tenantID, userID, slot)
	if err != nil {
		return SlotView{}, false, err
	}
	if row == nil {
		return SlotView{}, false, nil
	}
	return SlotView{
		Ref:       row.Ref,
		BaseURL:   row.BaseURL,
		Protocol:  row.Protocol,
		KeyFP:     row.KeyFP,
		UpdatedAt: row.UpdatedAt.UTC(),
	}, true, nil
}

// Effective 走完整条顺序，带缓存。给记忆抽取和向量化用。
func (r *Resolver) Effective(ctx context.Context, tenantID, userID string, slot SlotName) (Effective, error) {
	if r == nil {
		return Effective{}, ErrNotWired
	}
	key := cacheKey(tenantID, userID, slot)
	if eff, ok := r.cached(key); ok {
		return eff, nil
	}
	eff, err := r.computeEffective(ctx, tenantID, userID, slot)
	if err != nil {
		return Effective{}, err
	}
	r.putCache(key, eff)
	return eff, nil
}

// computeEffective 是三级解析的真身。五跳的顺序在这里。
func (r *Resolver) computeEffective(ctx context.Context, tenantID, userID string, slot SlotName) (Effective, error) {
	orgVersion := ""
	orgAgent, orgFound, ver, err := r.opts.Org.LookupOrgAgent(ctx, tenantID)
	if err != nil {
		return Effective{}, err
	}
	orgVersion = ver

	switch slot {
	case SlotAgent:
		// 用户填的 agent → 组织的 ModelRef → 实例默认
		if rec, ok, err := r.UserSlot(ctx, tenantID, userID, SlotAgent); err != nil {
			return Effective{}, err
		} else if ok {
			return r.userEffective(SlotAgent, SlotAgent, tenantID, userID, rec, orgVersion), nil
		}
		if orgFound && strings.TrimSpace(orgAgent.Ref) != "" {
			return r.orgEffective(SlotAgent, SlotAgent, tenantID, orgAgent, orgVersion), nil
		}
		return r.instanceEffective(SlotAgent, SlotAgent, r.opts.InstanceRef, orgVersion), nil

	case SlotMemoryExtract:
		// 五跳：用户的抽取 → 组织的抽取 → 用户的 agent → 组织的 agent → 实例默认
		if rec, ok, err := r.UserSlot(ctx, tenantID, userID, SlotMemoryExtract); err != nil {
			return Effective{}, err
		} else if ok {
			return r.userEffective(SlotMemoryExtract, SlotMemoryExtract, tenantID, userID, rec, orgVersion), nil
		}
		orgExtract, found, ver, err := r.opts.Org.LookupOrgSlot(ctx, tenantID, SlotMemoryExtract)
		if err != nil {
			return Effective{}, err
		}
		if ver != "" {
			orgVersion = ver
		}
		if found && strings.TrimSpace(orgExtract.Ref) != "" {
			return r.orgEffective(SlotMemoryExtract, SlotMemoryExtract, tenantID, orgExtract, orgVersion), nil
		}
		if rec, ok, err := r.UserSlot(ctx, tenantID, userID, SlotAgent); err != nil {
			return Effective{}, err
		} else if ok {
			return r.userEffective(SlotMemoryExtract, SlotAgent, tenantID, userID, rec, orgVersion), nil
		}
		if orgFound && strings.TrimSpace(orgAgent.Ref) != "" {
			return r.orgEffective(SlotMemoryExtract, SlotAgent, tenantID, orgAgent, orgVersion), nil
		}
		return r.instanceEffective(SlotMemoryExtract, SlotAgent, r.opts.InstanceRef, orgVersion), nil

	case SlotEmbedding:
		// 三跳：用户 → 组织 → 实例默认（实例默认只在 TAKO_MEMORY_VECTOR=on 时才有）
		if rec, ok, err := r.UserSlot(ctx, tenantID, userID, SlotEmbedding); err != nil {
			return Effective{}, err
		} else if ok {
			return r.userEffective(SlotEmbedding, SlotEmbedding, tenantID, userID, rec, orgVersion), nil
		}
		orgEmbed, found, ver, err := r.opts.Org.LookupOrgSlot(ctx, tenantID, SlotEmbedding)
		if err != nil {
			return Effective{}, err
		}
		if ver != "" {
			orgVersion = ver
		}
		if found && strings.TrimSpace(orgEmbed.Ref) != "" {
			return r.orgEffective(SlotEmbedding, SlotEmbedding, tenantID, orgEmbed, orgVersion), nil
		}
		if !r.opts.InstanceEmbeddingEnabled {
			return Effective{Slot: SlotEmbedding, Level: LevelNone}, nil
		}
		return r.instanceEffective(SlotEmbedding, SlotEmbedding, "", orgVersion), nil
	}
	return Effective{}, ErrInvalidSlot
}

// userEffective 拼出用户级那一份的生效结果。
func (r *Resolver) userEffective(slot, via SlotName, tenantID, userID string, rec Slot, orgVersion string) Effective {
	return Effective{
		Slot:        slot,
		Level:       LevelUser,
		Origin:      UserOrigin(tenantID, userID),
		Record:      rec,
		Fingerprint: r.fingerprint(rec.APIKey),
		Version:     recordVersion(rec, r.fingerprint(rec.APIKey), orgVersion),
		Via:         via,
	}
}

// orgEffective 拼出组织级那一份的生效结果。
func (r *Resolver) orgEffective(slot, via SlotName, tenantID string, rec Slot, orgVersion string) Effective {
	fp := r.fingerprint(rec.APIKey)
	return Effective{
		Slot:        slot,
		Level:       LevelOrg,
		Origin:      OrgOrigin(tenantID),
		Record:      rec,
		Fingerprint: fp,
		Version:     recordVersion(rec, fp, orgVersion),
		Via:         via,
	}
}

// instanceEffective 拼出实例默认那一份的生效结果。
//
// 实例默认**不经过 Slot 记录**：由宿主按今天的取法自己处理（TAKO_MODEL + 进程环境密钥）。
// 这里只把级别与命名空间标出来，引用留空——宿主补。
func (r *Resolver) instanceEffective(slot, via SlotName, ref, orgVersion string) Effective {
	return Effective{
		Slot:    slot,
		Level:   LevelInstance,
		Origin:  InstanceOrigin,
		Record:  Slot{Ref: ref},
		Version: recordVersion(Slot{Ref: ref}, "", orgVersion),
		Via:     via,
	}
}

// recordVersion 是生效记录的版本号：记录内容哈希 + 组织配置原文哈希的前 16 位十六进制。
//
// 记**指纹**而不是密钥明文：密钥换了指纹就变，版本就变，客户端缓存就换新；
// 而版本号会进日志（assemble 那行 cache=），明文不该经过那里。
func recordVersion(rec Slot, fingerprint, orgVersion string) string {
	content := rec.Ref + "\x00" + rec.BaseURL + "\x00" + rec.Protocol + "\x00" + fingerprint
	sum := sha256.Sum256([]byte(content))
	if len(orgVersion) > 16 {
		orgVersion = orgVersion[:16]
	}
	return hex.EncodeToString(sum[:]) + orgVersion
}

// ===== 缓存 =====

func cacheKey(tenantID, userID string, slot SlotName) string {
	return tenantID + "\x00" + userID + "\x00" + string(slot)
}

func (r *Resolver) cached(key string) (Effective, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.cache[key]
	if !ok {
		return Effective{}, false
	}
	if r.now().After(entry.expires) {
		delete(r.cache, key)
		return Effective{}, false
	}
	return entry.eff, true
}

func (r *Resolver) putCache(key string, eff Effective) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cache[key] = cacheEntry{eff: eff, expires: r.now().Add(cacheTTL)}
}

// invalidateUser 丢这一位用户的三格。
func (r *Resolver) invalidateUser(tenantID, userID string) {
	prefix := tenantID + "\x00" + userID + "\x00"
	r.mu.Lock()
	defer r.mu.Unlock()
	for key := range r.cache {
		if strings.HasPrefix(key, prefix) {
			delete(r.cache, key)
		}
	}
}

// invalidateTenant 丢这个租户的全部。
func (r *Resolver) invalidateTenant(tenantID string) {
	prefix := tenantID + "\x00"
	r.mu.Lock()
	defer r.mu.Unlock()
	for key := range r.cache {
		if strings.HasPrefix(key, prefix) {
			delete(r.cache, key)
		}
	}
}

// ===== 写 =====

// WriteInput 是写一格的入参。
type WriteInput struct {
	TenantID string
	UserID   string
	Slot     SlotName
	// Ref 是模型引用，必填。
	Ref string
	// BaseURL 是自定义地址，空串 = 用厂商目录里的默认地址。
	BaseURL string
	// Protocol 是空串 / openai / anthropic。
	Protocol string
	// APIKey 是新密钥。KeepKey 为 true 时这个字段被忽略。
	APIKey string
	// KeepKey = 保留旧密钥（apiKey 给了「••••」或整个键缺席）。
	KeepKey bool
	// UpdatedBy 是写的人（管理员代配时是管理员）。
	UpdatedBy string
}

// Save 校验并写下一格。返回写完之后的视图（密钥永不回显）。
func (r *Resolver) Save(ctx context.Context, in WriteInput) (SlotView, error) {
	if r == nil {
		return SlotView{}, ErrNotWired
	}
	// 顺序：形状（引用/协议/密钥）→ 地址归一 → 「保留旧密钥」的处置（121005）→ 全量校验。
	// 121005 放在全量校验之前：厂商或地址变了这件事，先于「这个地址通不通」讲给用户听。
	if err := ValidateRef(strings.TrimSpace(in.Ref)); err != nil {
		return SlotView{}, err
	}
	if err := ValidateProtocol(strings.TrimSpace(in.Protocol)); err != nil {
		return SlotView{}, err
	}
	if !in.KeepKey {
		if err := ValidateAPIKey(in.APIKey); err != nil {
			return SlotView{}, err
		}
	}
	baseURL, err := NormalizeBaseURL(in.BaseURL)
	if err != nil {
		return SlotView{}, err
	}
	old, err := r.loadRow(ctx, in.TenantID, in.UserID, in.Slot)
	if err != nil {
		return SlotView{}, err
	}
	var oldSlot Slot
	if old != nil {
		oldSlot, err = r.rowToSlot(old)
		if err != nil {
			return SlotView{}, err
		}
	}
	rec, err := r.prepareSlot(in, oldSlot, old, baseURL)
	if err != nil {
		return SlotView{}, err
	}
	if err := r.ValidateSlot(ctx, in.TenantID, in.UserID, in.Slot, rec, LevelUser); err != nil {
		return SlotView{}, err
	}
	sealed := ""
	fp := ""
	if rec.APIKey != "" {
		sealed, err = r.opts.Sealer.Seal(rec.APIKey)
		if err != nil {
			return SlotView{}, err
		}
		fp = r.opts.Sealer.Fingerprint(rec.APIKey)
	}
	now := r.now().UTC()
	row := ModelSlotSetting{
		TenantID:     in.TenantID,
		UserID:       in.UserID,
		Slot:         string(in.Slot),
		Ref:          rec.Ref,
		BaseURL:      rec.BaseURL,
		Protocol:     rec.Protocol,
		APIKeySealed: sealed,
		KeyFP:        fp,
		UpdatedBy:    in.UpdatedBy,
		Version:      1,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if old != nil {
		row.CreatedAt = old.CreatedAt
		row.Version = old.Version + 1
	}
	if err := r.opts.DB.WithContext(ctx).Save(&row).Error; err != nil {
		return SlotView{}, err
	}
	r.afterWrite(ctx, in.TenantID, in.UserID)
	return SlotView{
		Ref:       row.Ref,
		BaseURL:   row.BaseURL,
		Protocol:  row.Protocol,
		KeyFP:     row.KeyFP,
		UpdatedAt: row.UpdatedAt,
	}, nil
}

// Delete 清掉一格。清完返回它还在不在（false = 本来就没有）。
func (r *Resolver) Delete(ctx context.Context, tenantID, userID string, slot SlotName) (bool, error) {
	if r == nil {
		return false, ErrNotWired
	}
	res := r.opts.DB.WithContext(ctx).
		Where("tenant_id = ? AND user_id = ? AND slot = ?", tenantID, userID, string(slot)).
		Delete(&ModelSlotSetting{})
	if res.Error != nil {
		return false, res.Error
	}
	r.afterWrite(ctx, tenantID, userID)
	return res.RowsAffected > 0, nil
}

// prepareSlot 把请求拼成一份记录：处理「保留旧密钥」与 121005。
func (r *Resolver) prepareSlot(in WriteInput, oldSlot Slot, old *ModelSlotSetting, baseURL string) (Slot, error) {
	rec := Slot{Ref: strings.TrimSpace(in.Ref), BaseURL: baseURL, Protocol: strings.TrimSpace(in.Protocol)}
	if in.KeepKey {
		if old != nil {
			// 保留旧密钥，但厂商或地址变了 → 旧密钥不能沿用（121005）。
			if !KeyKeepAllowed(oldSlot, rec) {
				return Slot{}, ErrKeyChanged
			}
			rec.APIKey = oldSlot.APIKey
		}
		return rec, nil
	}
	rec.APIKey = in.APIKey
	return rec, nil
}

// KeyKeepAllowed 判断「保留旧密钥」时厂商与地址有没有变。变了就不能沿用旧密钥。
func KeyKeepAllowed(old, next Slot) bool {
	return SlotProvider(old.Ref) == SlotProvider(next.Ref) && old.BaseURL == next.BaseURL
}

// ValidateSlot 校验一格（不落库）。写用户级与写组织级都用它。
//
// 校验表（doc/109 M4）：引用格式、地址格式、密钥格式、协议、厂商在不在目录里、
// 本地试解析；embedding 格还要实测维度并试建空间。
func (r *Resolver) ValidateSlot(ctx context.Context, tenantID, userID string, slot SlotName, rec Slot, level Level) error {
	if r == nil {
		return ErrNotWired
	}
	if _, ok := ParseSlotName(string(slot)); !ok {
		return ErrInvalidSlot
	}
	if err := ValidateRef(rec.Ref); err != nil {
		return err
	}
	baseURL, err := NormalizeBaseURL(rec.BaseURL)
	if err != nil {
		return err
	}
	rec.BaseURL = baseURL
	if err := ValidateProtocol(rec.Protocol); err != nil {
		return err
	}
	if err := ValidateAPIKey(rec.APIKey); err != nil {
		return err
	}
	if rec.BaseURL != "" {
		if err := CheckOutboundAddress(ctx, rec.BaseURL, r.opts.Policy, r.opts.Lookup); err != nil {
			return err
		}
	}
	provider, inCatalog := r.opts.Local.Provider(ctx, SlotProvider(rec.Ref))
	if rec.BaseURL == "" && !inCatalog {
		return fmt.Errorf("%w：%s", ErrProviderUnknown, SlotProvider(rec.Ref))
	}
	env, err := r.slotEnv(ctx, tenantID, userID, slot, rec, provider, level)
	if err != nil {
		return err
	}
	resolved, err := r.opts.Local.ResolveLocal(ctx, SlotRef(SlotEnvInput{TenantID: tenantID, UserID: userID, Slot: slot, Record: rec, Provider: provider}), env)
	if err != nil {
		return fmt.Errorf("%w：%v", ErrInvalidRef, err)
	}
	if resolved.ModelID == "" {
		return fmt.Errorf("%w：解析不出模型名", ErrInvalidRef)
	}
	if slot == SlotEmbedding {
		if err := r.probeEmbedding(ctx, tenantID, userID, rec, resolved); err != nil {
			return err
		}
	}
	return nil
}

// probeEmbedding 实测维度并试建空间。
func (r *Resolver) probeEmbedding(ctx context.Context, tenantID, userID string, rec Slot, resolved LocalResolved) error {
	if r.opts.Prober == nil {
		return fmt.Errorf("%w：embedding 实测没有装配", ErrEmbedProbe)
	}
	base := rec.BaseURL
	if base == "" {
		base = resolved.BaseURL
	}
	if base == "" {
		return fmt.Errorf("%w：这个模型没有地址，测不了维度", ErrEmbedProbe)
	}
	dim, err := r.opts.Prober.ProbeDim(ctx, ProbeInput{
		BaseURL: base,
		APIKey:  rec.APIKey,
		Model:   resolved.ModelID,
		Timeout: 20 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("%w：%v", ErrEmbedProbe, err)
	}
	if dim <= 0 {
		return fmt.Errorf("%w：返回了空向量", ErrEmbedProbe)
	}
	if dim > MaxEmbedDim {
		return fmt.Errorf("%w：实测 %d 维，上限 %d 维", ErrEmbedDimTooLarge, dim, MaxEmbedDim)
	}
	if r.opts.Spaces != nil {
		if _, err := r.opts.Spaces.EnsureSpace(ctx, EnsureSpaceInput{
			TenantID: tenantID, UserID: userID, Slot: SlotEmbedding,
			Ref: rec.Ref, BaseURL: rec.BaseURL, Dim: dim,
		}); err != nil {
			return fmt.Errorf("%w：%v", ErrEmbedProbe, err)
		}
	}
	return nil
}

// slotEnv 拼出校验这一次解析要用的完整环境：底噪 + 这一格的那几对。
func (r *Resolver) slotEnv(ctx context.Context, tenantID, userID string, slot SlotName, rec Slot, provider ProviderInfo, level Level) (map[string]string, error) {
	pairs, err := BuildSlotEnv(SlotEnvInput{
		TenantID: tenantID, UserID: userID, Slot: slot, Record: rec, Provider: provider,
	})
	if err != nil {
		return nil, err
	}
	base := []string{}
	if r.opts.Env != nil {
		base, err = r.opts.Env.BaseEnv(ctx, tenantID, level)
		if err != nil {
			return nil, err
		}
	}
	return PairsToMap(append(append([]string{}, base...), pairs...)), nil
}

// SlotEnvInput 是算「这一格额外要叠进环境的几对」时需要的。
type SlotEnvInput struct {
	TenantID string
	UserID   string
	Slot     SlotName
	Record   Slot
	// Provider 是厂商目录里这家厂商的信息。目录里没有时零值。
	Provider ProviderInfo
}

// BuildSlotEnv 算这一格要叠进环境的那几对。
//
// 两种形状（doc/109 M4 §「用户一格怎么变成模型客户端」）：
//   - 地址留空且厂商在目录里：`<厂商的密钥变量名>=<apiKey>`，引用就是 ref 本身；
//   - 地址非空：厂商标签换成 u<12 位十六进制>，三个变量对**总是给**
//     （协议留空按 openai——Flow 那一处的严格解析不认回退）。
func BuildSlotEnv(in SlotEnvInput) ([]string, error) {
	if in.Record.BaseURL == "" {
		if in.Provider.ID == "" {
			return nil, fmt.Errorf("%w：%s", ErrProviderUnknown, SlotProvider(in.Record.Ref))
		}
		// 目录里这家厂商没有密钥变量名（本地模型）或这一格没给密钥：不给密钥变量对。
		if in.Provider.APIKeyEnv == "" || in.Record.APIKey == "" {
			return nil, nil
		}
		return []string{in.Provider.APIKeyEnv + "=" + in.Record.APIKey}, nil
	}
	token := CustomToken(CustomTag(in.TenantID, in.UserID, in.Slot))
	protocol := in.Record.Protocol
	if protocol == "" {
		protocol = "openai"
	}
	return []string{
		"TAKO_PROVIDER_" + token + "_API_KEY=" + in.Record.APIKey,
		"TAKO_PROVIDER_" + token + "_BASE_URL=" + in.Record.BaseURL,
		"TAKO_PROVIDER_" + token + "_PROTOCOL=" + protocol,
	}, nil
}

// SlotRef 按这一格算出给解析器用的引用。
//
// 地址留空：就是 ref 本身。地址非空：厂商标签换成 u<12 位十六进制>，模型部分原样跟上。
func SlotRef(in SlotEnvInput) string {
	if in.Record.BaseURL == "" {
		return in.Record.Ref
	}
	return CustomTag(in.TenantID, in.UserID, in.Slot) + "/" + SlotModelID(in.Record.Ref)
}

// PairsToMap 把 KEY=VALUE 列表收成 map。后出现的同名键盖住前面的。
func PairsToMap(pairs []string) map[string]string {
	out := map[string]string{}
	for _, pair := range pairs {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		out[k] = v
	}
	return out
}

// fingerprint 算一把密钥的指纹。空密钥是空串。
func (r *Resolver) fingerprint(plain string) string {
	if r == nil || r.opts.Sealer == nil || plain == "" {
		return ""
	}
	return r.opts.Sealer.Fingerprint(plain)
}

// ===== 表 =====

func (r *Resolver) loadRow(ctx context.Context, tenantID, userID string, slot SlotName) (*ModelSlotSetting, error) {
	var row ModelSlotSetting
	err := r.opts.DB.WithContext(ctx).
		Where("tenant_id = ? AND user_id = ? AND slot = ?", tenantID, userID, string(slot)).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// rowToSlot 把一行还原成一份记录（密钥解封）。
func (r *Resolver) rowToSlot(row *ModelSlotSetting) (Slot, error) {
	plain := ""
	if row.APIKeySealed != "" {
		var err error
		plain, err = r.opts.Sealer.Open(row.APIKeySealed)
		if err != nil {
			return Slot{}, err
		}
	}
	return Slot{
		Ref:      row.Ref,
		BaseURL:  row.BaseURL,
		Protocol: row.Protocol,
		APIKey:   plain,
	}, nil
}

// afterWrite 写完之后的收尾：本地丢缓存 + 发广播。
//
// 广播尽力而为：发不出去只打一条错误日志，**不算保存失败**——60 秒的兜底会追上。
func (r *Resolver) afterWrite(ctx context.Context, tenantID, userID string) {
	r.invalidateUser(tenantID, userID)
	if r.opts.Bus == nil {
		return
	}
	msg, err := json.Marshal(changeMsg{Tenant: tenantID, User: userID})
	if err != nil {
		return
	}
	if err := r.opts.Bus.Publish(ctx, ChangeChannel, msg); err != nil {
		log.Printf("modelconfig: 广播变更失败 tenant=%s: %v", tenantID, err)
	}
}

// OrgChanged 组织配置改了：本进程丢这个租户的全部并发一条广播。
func (r *Resolver) OrgChanged(ctx context.Context, tenantID string) {
	r.invalidateTenant(tenantID)
	if r.opts.Bus == nil {
		return
	}
	msg, err := json.Marshal(changeMsg{Tenant: tenantID, User: ""})
	if err != nil {
		return
	}
	if err := r.opts.Bus.Publish(ctx, ChangeChannel, msg); err != nil {
		log.Printf("modelconfig: 广播组织变更失败 tenant=%s: %v", tenantID, err)
	}
}

// SortedSlotNames 把格名按固定顺序排好（agent → memory.extract → embedding）。
func SortedSlotNames() []SlotName {
	out := append([]SlotName{}, AllSlots...)
	sort.SliceStable(out, func(i, j int) bool {
		return slotOrder(out[i]) < slotOrder(out[j])
	})
	return out
}

func slotOrder(slot SlotName) int {
	for i, s := range AllSlots {
		if s == slot {
			return i
		}
	}
	return len(AllSlots)
}
