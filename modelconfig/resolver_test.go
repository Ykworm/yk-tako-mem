// 本文件：三级解析（五跳）、本地缓存、变更广播、写入路径的单测。
package modelconfig

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// ===== 测试替身 =====

// fakeSealer 是加解密与指纹的替身。指纹算法照宿主（sha256 前 6 字节 = 12 位十六进制）。
type fakeSealer struct{}

func (fakeSealer) Seal(plain string) (string, error) {
	if plain == "" {
		return "", nil
	}
	return "seal2:" + plain, nil
}

func (fakeSealer) Open(sealed string) (string, error) {
	return strings.TrimPrefix(sealed, "seal2:"), nil
}

func (fakeSealer) Fingerprint(plain string) string {
	if plain == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(plain))
	return hex.EncodeToString(sum[:6])
}

// fakeBus 是进程内的广播。发不出去时可以拨 publishErr。
type fakeBus struct {
	mu         sync.Mutex
	messages   [][]byte
	handlers   []func([]byte)
	publishErr error
}

func (b *fakeBus) Publish(ctx context.Context, channel string, msg []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.publishErr != nil {
		return b.publishErr
	}
	b.messages = append(b.messages, append([]byte{}, msg...))
	return nil
}

func (b *fakeBus) Subscribe(ctx context.Context, channel string, handle func(msg []byte)) (func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handlers = append(b.handlers, handle)
	return func() {}, nil
}

// deliver 把一条消息发给所有订阅者（模拟别的副本发来的广播）。
func (b *fakeBus) deliver(msg []byte) {
	b.mu.Lock()
	handlers := append([]func([]byte){}, b.handlers...)
	b.mu.Unlock()
	for _, h := range handlers {
		h(msg)
	}
}

// lastMessage 返回最近一条广播。
func (b *fakeBus) lastMessage() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.messages) == 0 {
		return nil
	}
	return b.messages[len(b.messages)-1]
}

// fakeOrg 是组织级配置（宿主那一侧是 tenant_settings 的 JSON 列）。
type fakeOrg struct {
	slots    map[SlotName]Slot
	agent    Slot
	hasAgent bool
	version  string
}

func (o *fakeOrg) LookupOrgSlot(ctx context.Context, tenantID string, slot SlotName) (Slot, bool, string, error) {
	rec, ok := o.slots[slot]
	if !ok || strings.TrimSpace(rec.Ref) == "" {
		return Slot{}, false, o.version, nil
	}
	return rec, true, o.version, nil
}

func (o *fakeOrg) LookupOrgAgent(ctx context.Context, tenantID string) (Slot, bool, string, error) {
	return o.agent, o.hasAgent, o.version, nil
}

// fakeEnv 是底噪环境（宿主那一侧是平台环境 + 组织 Secrets）。
type fakeEnv struct {
	pairs []string
	// levelSeen 记下最近一次问的是哪一档——用来验「用户级不认组织 Secrets 的 *_BASE_URL」。
	mu        sync.Mutex
	levelSeen Level
}

func (e *fakeEnv) BaseEnv(ctx context.Context, tenantID string, level Level) ([]string, error) {
	e.mu.Lock()
	e.levelSeen = level
	e.mu.Unlock()
	return append([]string{}, e.pairs...), nil
}

// fakeLocal 是厂商目录的替身。
type fakeLocal struct {
	providers map[string]ProviderInfo
	// failRef 让某条引用解析不过（模拟「本地试解析不过就拒绝」）。
	failRef map[string]error
}

func (l fakeLocal) ResolveLocal(ctx context.Context, ref string, env map[string]string) (LocalResolved, error) {
	if err := l.failRef[ref]; err != nil {
		return LocalResolved{}, err
	}
	provider := SlotProvider(ref)
	info, ok := l.providers[provider]
	if !ok {
		return LocalResolved{}, fmt.Errorf("未知厂商 %s", provider)
	}
	return LocalResolved{
		Provider: provider,
		ModelID:  SlotModelID(ref),
		BaseURL:  info.BaseURL,
		Protocol: info.Protocol,
	}, nil
}

func (l fakeLocal) Provider(ctx context.Context, id string) (ProviderInfo, bool) {
	info, ok := l.providers[id]
	return info, ok
}

// fakeProber 是 embedding 维度实测的替身。
type fakeProber struct {
	dim   int
	err   error
	calls int
}

func (p *fakeProber) ProbeDim(ctx context.Context, in ProbeInput) (int, error) {
	p.calls++
	if p.err != nil {
		return 0, p.err
	}
	return p.dim, nil
}

// fakeSpaces 是索引空间钩子的替身。
type fakeSpaces struct {
	calls int
	dim   int
}

func (s *fakeSpaces) EnsureSpace(ctx context.Context, in EnsureSpaceInput) (string, error) {
	s.calls++
	s.dim = in.Dim
	return "sp_test", nil
}

// ===== 夹具 =====

const testPGAdminDSN = "host=127.0.0.1 port=5433 dbname=postgres sslmode=disable"

func testPGDSN(db string) string {
	return fmt.Sprintf("host=127.0.0.1 port=5433 dbname=%s sslmode=disable", db)
}

// 整个包共用**一个**一次性库，用例之间用 TRUNCATE 隔开。
//
// 为什么不是每个用例各建一个库：包内测试顺序跑，一表一库会把 PG 的
// 建库/装扩展压力放大到用例数（2026-12-06 实测 25 个），与并行的 memory 包
// 抢同一台 PG 时会让对方偶发失败（那边 CREATE EXTENSION pg_search 偶发没装上）。
var (
	sharedOnce  sync.Once
	sharedDB    *gorm.DB
	sharedErr   error
	sharedName  string
	sharedAdmin *gorm.DB
)

// openSharedDB 建库 + 迁移，只做一次。
func openSharedDB() {
	sharedOnce.Do(func() {
		admin, err := gorm.Open(postgres.Open(testPGAdminDSN), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
		if err != nil {
			sharedErr = fmt.Errorf("连 5433 失败（PG 需先起着）: %w", err)
			return
		}
		sharedAdmin = admin
		sharedName = fmt.Sprintf("tako_memcfg_%d", time.Now().UnixNano())
		if err := admin.Exec("CREATE DATABASE " + sharedName).Error; err != nil {
			sharedErr = fmt.Errorf("CREATE DATABASE %s: %w", sharedName, err)
			return
		}
		db, err := gorm.Open(postgres.Open(testPGDSN(sharedName)), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
		if err != nil {
			sharedErr = fmt.Errorf("连临时库失败: %w", err)
			return
		}
		sharedDB = db
		if err := Migrate(db, "public"); err != nil {
			sharedErr = fmt.Errorf("迁移失败: %w", err)
		}
	})
}

// TestMain 建库、跑用例、删库。
func TestMain(m *testing.M) {
	openSharedDB()
	code := m.Run()
	if sharedDB != nil {
		if sqlDB, err := sharedDB.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
	if sharedAdmin != nil {
		_ = sharedAdmin.Exec("DROP DATABASE IF EXISTS " + sharedName + " WITH (FORCE)").Error
		if sqlDB, err := sharedAdmin.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
	os.Exit(code)
}

// testDB 给出**干净的**库句柄：同一个库，每次先把表清空（用例之间彼此不可见）。
func testDB(t *testing.T) *gorm.DB {
	t.Helper()
	openSharedDB()
	if sharedErr != nil {
		t.Fatalf("起临时库失败: %v", sharedErr)
	}
	if err := sharedDB.Exec("TRUNCATE TABLE model_slot_settings").Error; err != nil {
		t.Fatalf("清表失败: %v", err)
	}
	return sharedDB
}

// fixture 装一套可用的解析器。
type fixture struct {
	resolver *modelconfigFixture
	bus      *fakeBus
	org      *fakeOrg
	env      *fakeEnv
	local    *fakeLocal
	prober   *fakeProber
	spaces   *fakeSpaces
	now      time.Time
}

// modelconfigFixture 只是给测试留个类型名（真身是 *Resolver）。
type modelconfigFixture = Resolver

func newFixture(t *testing.T, db *gorm.DB) *fixture {
	t.Helper()
	f := &fixture{
		bus: &fakeBus{},
		org: &fakeOrg{slots: map[SlotName]Slot{}, version: "orgversion0000"},
		env: &fakeEnv{pairs: []string{"DEEPSEEK_API_KEY=org-key"}},
		local: &fakeLocal{providers: map[string]ProviderInfo{
			"openai":   {ID: "openai", APIKeyEnv: "OPENAI_API_KEY", BaseURL: "https://api.openai.com/v1", Protocol: "openai"},
			"deepseek": {ID: "deepseek", APIKeyEnv: "DEEPSEEK_API_KEY", BaseURL: "https://api.deepseek.com/v1", Protocol: "openai"},
		}},
		prober: &fakeProber{dim: 1024},
		spaces: &fakeSpaces{},
		now:    time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC),
	}
	f.resolver = NewResolver(Options{
		DB:     db,
		Sealer: fakeSealer{},
		Bus:    f.bus,
		Org:    f.org,
		Env:    f.env,
		Local:  f.local,
		Prober: f.prober,
		Spaces: f.spaces,
		Lookup: func(ctx context.Context, host string) ([]string, error) { return nil, nil },
		Now:    func() time.Time { return f.now },
	})
	return f
}

// writeSlot 直接写一行用户级记录（绕开校验，测解析用）。
func (f *fixture) writeSlot(t *testing.T, tenantID, userID string, slot SlotName, rec Slot) {
	t.Helper()
	sealed, err := fakeSealer{}.Seal(rec.APIKey)
	if err != nil {
		t.Fatal(err)
	}
	row := ModelSlotSetting{
		TenantID:     tenantID,
		UserID:       userID,
		Slot:         string(slot),
		Ref:          rec.Ref,
		BaseURL:      rec.BaseURL,
		Protocol:     rec.Protocol,
		APIKeySealed: sealed,
		KeyFP:        fakeSealer{}.Fingerprint(rec.APIKey),
		UpdatedBy:    userID,
		Version:      1,
		CreatedAt:    f.now,
		UpdatedAt:    f.now,
	}
	if err := f.resolver.opts.DB.Save(&row).Error; err != nil {
		t.Fatal(err)
	}
}

// ===== 五跳 =====

func TestEffectiveMemoryExtractFiveHops(t *testing.T) {
	ctx := context.Background()

	t.Run("第一跳：用户的记忆抽取", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		f.writeSlot(t, "t1", "u1", SlotMemoryExtract, Slot{Ref: "openai/gpt-4o", APIKey: "user-key"})
		f.org.slots[SlotMemoryExtract] = Slot{Ref: "deepseek/deepseek-chat", APIKey: "org-key"}
		f.org.agent = Slot{Ref: "deepseek/deepseek-chat"}
		f.org.hasAgent = true
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotMemoryExtract)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelUser || eff.Via != SlotMemoryExtract {
			t.Fatalf("level/via = %s/%s, want user/memory.extract", eff.Level, eff.Via)
		}
		if eff.Record.Ref != "openai/gpt-4o" {
			t.Fatalf("ref = %q, want openai/gpt-4o", eff.Record.Ref)
		}
	})

	t.Run("第二跳：组织的记忆抽取", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		f.org.slots[SlotMemoryExtract] = Slot{Ref: "deepseek/deepseek-chat", APIKey: "org-key"}
		f.org.agent = Slot{Ref: "openai/gpt-4o"}
		f.org.hasAgent = true
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotMemoryExtract)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelOrg || eff.Via != SlotMemoryExtract {
			t.Fatalf("level/via = %s/%s, want org/memory.extract", eff.Level, eff.Via)
		}
		if eff.Record.APIKey != "org-key" {
			t.Fatalf("apiKey = %q, want org-key", eff.Record.APIKey)
		}
	})

	t.Run("第三跳：用户的 agent（抽取格两处都没填时）", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		// 用户填了 agent 格；组织**没填**抽取格 —— 于是第三跳命中。
		f.writeSlot(t, "t1", "u1", SlotAgent, Slot{Ref: "openai/gpt-4o", APIKey: "user-key"})
		f.org.agent = Slot{Ref: "deepseek/deepseek-chat"}
		f.org.hasAgent = true
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotMemoryExtract)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelUser || eff.Via != SlotAgent {
			t.Fatalf("level/via = %s/%s, want user/agent", eff.Level, eff.Via)
		}
	})

	t.Run("抽取格两处都填了：组织的抽取格先于用户的 agent（跳序）", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		f.writeSlot(t, "t1", "u1", SlotAgent, Slot{Ref: "openai/gpt-4o", APIKey: "user-key"})
		f.org.slots[SlotMemoryExtract] = Slot{Ref: "deepseek/deepseek-chat", APIKey: "org-key"}
		f.org.agent = Slot{Ref: "openai/gpt-4o"}
		f.org.hasAgent = true
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotMemoryExtract)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelOrg || eff.Via != SlotMemoryExtract {
			t.Fatalf("level/via = %s/%s, want org/memory.extract（组织的抽取格先于用户的 agent）", eff.Level, eff.Via)
		}
	})

	t.Run("第四跳：组织的 agent", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		f.org.agent = Slot{Ref: "openai/gpt-4o"}
		f.org.hasAgent = true
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotMemoryExtract)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelOrg || eff.Via != SlotAgent {
			t.Fatalf("level/via = %s/%s, want org/agent", eff.Level, eff.Via)
		}
	})

	t.Run("第五跳：实例默认", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotMemoryExtract)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelInstance {
			t.Fatalf("level = %s, want instance", eff.Level)
		}
		if eff.Origin != InstanceOrigin {
			t.Fatalf("origin = %q, want %q", eff.Origin, InstanceOrigin)
		}
	})
}

func TestEffectiveEmbeddingThreeHops(t *testing.T) {
	ctx := context.Background()

	t.Run("第一跳：用户填的 embedding 格", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		f.writeSlot(t, "t1", "u1", SlotEmbedding, Slot{Ref: "openai/text-embedding-3-small", APIKey: "user-key"})
		f.org.slots[SlotEmbedding] = Slot{Ref: "deepseek/embed", APIKey: "org-key"}
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotEmbedding)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelUser || eff.Record.Ref != "openai/text-embedding-3-small" {
			t.Fatalf("level/ref = %s/%q, want user/openai/text-embedding-3-small", eff.Level, eff.Record.Ref)
		}
	})

	t.Run("第二跳：组织填的 embedding 格", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		f.org.slots[SlotEmbedding] = Slot{Ref: "deepseek/embed", APIKey: "org-key"}
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotEmbedding)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelOrg || eff.Via != SlotEmbedding {
			t.Fatalf("level/via = %s/%s, want org/embedding", eff.Level, eff.Via)
		}
	})

	t.Run("没配且向量开关关着：没有生效配置", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotEmbedding)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelNone {
			t.Fatalf("level = %s, want none", eff.Level)
		}
	})

	t.Run("没配但向量开关开着：落到实例默认", func(t *testing.T) {
		f := newFixture(t, testDB(t))
		f.resolver.opts.InstanceEmbeddingEnabled = true
		eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotEmbedding)
		if err != nil {
			t.Fatal(err)
		}
		if eff.Level != LevelInstance {
			t.Fatalf("level = %s, want instance", eff.Level)
		}
	})
}

func TestUserSlotDoesNotFallBackAcrossSlots(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	// 用户只填了 agent 格：问 memory.extract 那一格必须找不到（不许跨格回退）。
	f.writeSlot(t, "t1", "u1", SlotAgent, Slot{Ref: "openai/gpt-4o", APIKey: "user-key"})
	rec, found, err := f.resolver.UserSlot(ctx, "t1", "u1", SlotMemoryExtract)
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Fatalf("UserSlot(memory.extract) 找到了 %+v, want 找不到", rec)
	}
}

// ===== 缓存与广播 =====

func TestEffectiveCacheHitAndInvalidation(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.org.agent = Slot{Ref: "openai/gpt-4o"}
	f.org.hasAgent = true

	first, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	// 改组织配置（但不通知）：缓存命中，仍是旧的那一份。
	f.org.agent = Slot{Ref: "deepseek/deepseek-chat"}
	second, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	if second.Record.Ref != first.Record.Ref {
		t.Fatalf("缓存没命中：%q vs %q", second.Record.Ref, first.Record.Ref)
	}
	// 组织配置变了 → OrgChanged 丢缓存。
	f.resolver.OrgChanged(ctx, "t1")
	third, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	if third.Record.Ref != "deepseek/deepseek-chat" {
		t.Fatalf("失效后仍是 %q, want deepseek/deepseek-chat", third.Record.Ref)
	}
}

func TestEffectiveCacheExpiresAfterTTL(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.org.agent = Slot{Ref: "openai/gpt-4o"}
	f.org.hasAgent = true
	if _, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent); err != nil {
		t.Fatal(err)
	}
	f.org.agent = Slot{Ref: "deepseek/deepseek-chat"}
	// 时间没动 → 命中。
	if _, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent); err != nil {
		t.Fatal(err)
	}
	// 过了兜底有效期（60 秒）→ 重新算。
	f.now = f.now.Add(61 * time.Second)
	eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	if eff.Record.Ref != "deepseek/deepseek-chat" {
		t.Fatalf("兜底过期后仍是 %q, want deepseek/deepseek-chat", eff.Record.Ref)
	}
}

func TestBroadcastInvalidatesOtherReplica(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.org.agent = Slot{Ref: "openai/gpt-4o"}
	f.org.hasAgent = true
	f.resolver.Start(ctx)
	if _, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent); err != nil {
		t.Fatal(err)
	}
	f.org.agent = Slot{Ref: "deepseek/deepseek-chat"}
	// 别的副本发来广播：收到就丢缓存。
	f.bus.deliver([]byte(`{"tenant":"t1","user":"u1"}`))
	eff, err := f.resolver.Effective(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	if eff.Record.Ref != "deepseek/deepseek-chat" {
		t.Fatalf("收到广播后仍是 %q, want deepseek/deepseek-chat", eff.Record.Ref)
	}
}

func TestOrgChangedBroadcastsTenantWide(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.resolver.OrgChanged(ctx, "t1")
	msg := string(f.bus.lastMessage())
	if !strings.Contains(msg, `"tenant":"t1"`) || !strings.Contains(msg, `"user":""`) {
		t.Fatalf("广播消息 = %s, want 租户级（user 为空）", msg)
	}
	if strings.Contains(msg, "key") {
		t.Fatalf("广播消息里带了密钥：%s", msg)
	}
}

func TestPublishFailureDoesNotFailSave(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.bus.publishErr = errors.New("redis 掉了")
	view, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", APIKey: "sk-x", UpdatedBy: "u1",
	})
	if err != nil {
		t.Fatalf("广播发不出去不该让保存失败：%v", err)
	}
	if view.KeyFP == "" {
		t.Fatalf("保存后没有指纹")
	}
}

// ===== 写入路径 =====

func TestSaveKeepsOldKeyWhenAbsentOrMasked(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	first, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", APIKey: "sk-first", UpdatedBy: "u1",
	})
	if err != nil {
		t.Fatal(err)
	}
	// 缺席 apiKey = 保留旧密钥。
	second, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o-mini", KeepKey: true, UpdatedBy: "u1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.KeyFP != first.KeyFP {
		t.Fatalf("保留旧密钥后指纹变了：%q vs %q", second.KeyFP, first.KeyFP)
	}
	rec, found, err := f.resolver.UserSlot(ctx, "t1", "u1", SlotAgent)
	if err != nil || !found {
		t.Fatalf("读回来失败：%v found=%v", err, found)
	}
	if rec.APIKey != "sk-first" {
		t.Fatalf("密钥 = %q, want sk-first", rec.APIKey)
	}
}

func TestSaveClearsKeyOnExplicitEmptyString(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	if _, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", APIKey: "sk-first", UpdatedBy: "u1",
	}); err != nil {
		t.Fatal(err)
	}
	view, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", APIKey: "", UpdatedBy: "u1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if view.KeyFP != "" {
		t.Fatalf("清掉密钥后还有指纹：%q", view.KeyFP)
	}
	rec, _, err := f.resolver.UserSlot(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	if rec.APIKey != "" {
		t.Fatalf("密钥 = %q, want 空", rec.APIKey)
	}
}

func TestSaveRejectsKeyChangeWhenKeepingOldKey(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	if _, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", APIKey: "sk-first", UpdatedBy: "u1",
	}); err != nil {
		t.Fatal(err)
	}
	// 厂商变了还要求保留旧密钥 → 121005。
	_, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "deepseek/deepseek-chat", KeepKey: true, UpdatedBy: "u1",
	})
	if !errors.Is(err, ErrKeyChanged) {
		t.Fatalf("err = %v, want ErrKeyChanged", err)
	}
	// 地址变了也一样。
	_, err = f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", BaseURL: "https://gw.example.com/v1", KeepKey: true, UpdatedBy: "u1",
	})
	if !errors.Is(err, ErrKeyChanged) {
		t.Fatalf("err = %v, want ErrKeyChanged", err)
	}
}

func TestSaveRejectsUnknownProviderWithoutBaseURL(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	_, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "nosuchvendor/some-model", APIKey: "sk-x", UpdatedBy: "u1",
	})
	if !errors.Is(err, ErrProviderUnknown) {
		t.Fatalf("err = %v, want ErrProviderUnknown", err)
	}
}

func TestSaveRejectsWhenLocalResolveFails(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.local.failRef = map[string]error{"openai/gpt-4o": errors.New("厂商 openai 还没有凭据")}
	_, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", APIKey: "sk-x", UpdatedBy: "u1",
	})
	if !errors.Is(err, ErrInvalidRef) {
		t.Fatalf("err = %v, want ErrInvalidRef", err)
	}
	if !strings.Contains(err.Error(), "还没有凭据") {
		t.Fatalf("报错文案 = %q, want 带出试解析的原因", err.Error())
	}
}

func TestSaveEmbeddingProbesDimension(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.prober.dim = 1024
	view, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotEmbedding,
		Ref: "openai/text-embedding-3-small", APIKey: "sk-x", UpdatedBy: "u1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if view.KeyFP == "" {
		t.Fatalf("保存后没有指纹")
	}
	if f.prober.calls != 1 {
		t.Fatalf("实测次数 = %d, want 1", f.prober.calls)
	}
	if f.spaces.calls != 1 || f.spaces.dim != 1024 {
		t.Fatalf("建空间钩子没被调或维度不对：calls=%d dim=%d", f.spaces.calls, f.spaces.dim)
	}
}

func TestSaveEmbeddingRejectsProbeFailure(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.prober.err = errors.New("连不上")
	_, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotEmbedding,
		Ref: "openai/text-embedding-3-small", APIKey: "sk-x", UpdatedBy: "u1",
	})
	if !errors.Is(err, ErrEmbedProbe) {
		t.Fatalf("err = %v, want ErrEmbedProbe", err)
	}
}

func TestSaveEmbeddingRejectsTooLargeDimension(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	f.prober.dim = MaxEmbedDim + 1
	_, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotEmbedding,
		Ref: "openai/text-embedding-3-small", APIKey: "sk-x", UpdatedBy: "u1",
	})
	if !errors.Is(err, ErrEmbedDimTooLarge) {
		t.Fatalf("err = %v, want ErrEmbedDimTooLarge", err)
	}
}

func TestDeleteRemovesSlot(t *testing.T) {
	ctx := context.Background()
	db := testDB(t)
	f := newFixture(t, db)
	if _, err := f.resolver.Save(ctx, WriteInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Ref: "openai/gpt-4o", APIKey: "sk-x", UpdatedBy: "u1",
	}); err != nil {
		t.Fatal(err)
	}
	existed, err := f.resolver.Delete(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	if !existed {
		t.Fatalf("Delete 说没删掉，但它在")
	}
	_, found, err := f.resolver.UserSlot(ctx, "t1", "u1", SlotAgent)
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Fatalf("删掉之后还在")
	}
}

// ===== 环境变量对 =====

func TestBuildSlotEnvCatalogProvider(t *testing.T) {
	pairs, err := BuildSlotEnv(SlotEnvInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Record:   Slot{Ref: "openai/gpt-4o", APIKey: "sk-x"},
		Provider: ProviderInfo{ID: "openai", APIKeyEnv: "OPENAI_API_KEY"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 1 || pairs[0] != "OPENAI_API_KEY=sk-x" {
		t.Fatalf("env = %v, want [OPENAI_API_KEY=sk-x]", pairs)
	}
}

func TestBuildSlotEnvCustomBaseURLGivesThreePairs(t *testing.T) {
	in := SlotEnvInput{
		TenantID: "t1", UserID: "u1", Slot: SlotAgent,
		Record:   Slot{Ref: "openai/gpt-4o", BaseURL: "https://gw.example.com/v1", Protocol: "", APIKey: "sk-x"},
		Provider: ProviderInfo{ID: "openai", APIKeyEnv: "OPENAI_API_KEY"},
	}
	pairs, err := BuildSlotEnv(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 3 {
		t.Fatalf("env = %v, want 三个变量对（密钥／地址／协议总是给）", pairs)
	}
	token := CustomToken(CustomTag("t1", "u1", SlotAgent))
	want := []string{
		"TAKO_PROVIDER_" + token + "_API_KEY=sk-x",
		"TAKO_PROVIDER_" + token + "_BASE_URL=https://gw.example.com/v1",
		"TAKO_PROVIDER_" + token + "_PROTOCOL=openai",
	}
	for i := range want {
		if pairs[i] != want[i] {
			t.Fatalf("env[%d] = %q, want %q", i, pairs[i], want[i])
		}
	}
	// 引用换成标签 + 模型名。
	if got := SlotRef(in); got != CustomTag("t1", "u1", SlotAgent)+"/gpt-4o" {
		t.Fatalf("SlotRef = %q, want 标签 + 模型名", got)
	}
}
