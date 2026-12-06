package memory

// 本文件：向量臂的**任务**——embed / reembed 两种新种类（doc/109 §9.3；施工包 M6）。
//
// 向量化**不在写入时同步算**（写路径多一次网络调用会拖慢工具响应）：
// 写入时只登记任务，任务那套的租约、重试、对账全部沿用现有 memory_jobs。
//
// 两种新任务登记时看旧行状态（**现有三种任务的行为一个字不变**）：
//
//	done    → 不动
//	failed  → 重置成 pending（尝试次数归零、下次可捡时间是现在、清掉上次错误）
//	pending → 不动
//	running → 不动
//
// 键：embed:<记忆id>:<空间>、reembed:<租户>:<用户>:<空间>。

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/Ykworm/yk-tako-mem/modelconfig"
)

// 补算时一条记忆要登记的空间数上限（施工包 M6 §「什么时候补向量」第 2 行）：
// 超过 32 个空间就只补前 32 个并记一条警告。
const memoryVectorMaxSpacesPerWrite = 32

// RegisterEmbedJob 登记一条 embed 任务：给一条记忆在某个空间补一份向量。
//
// 键是 embed:<记忆id>:<空间>。同一对重复登记复用同一行（不堆重复任务）。
func (s *Service) RegisterEmbedJob(ctx context.Context, tenantID, userID, itemID, spaceID string) error {
	return s.RegisterEmbedJobTx(ctx, s.db, tenantID, userID, itemID, spaceID)
}

// RegisterEmbedJobTx 是登记写口的本体（**可以跑在调用方的事务里**——
// 写记忆与登记补算任务在同一笔事务里，登记不成就一起回滚）。
func (s *Service) RegisterEmbedJobTx(ctx context.Context, db *gorm.DB, tenantID, userID, itemID, spaceID string) error {
	if db == nil {
		db = s.db
	}
	if itemID == "" || spaceID == "" {
		return nil
	}
	dedup := "embed:" + itemID + ":" + spaceID
	return s.registerVectorJob(ctx, db, MemoryJobSpec{
		TenantID: tenantID,
		UserID:   userID,
		Kind:     MemoryJobKindEmbed,
		TargetID: itemID,
	}, dedup)
}

// RegisterReembedJob 登记一条 reembed 任务：把这位用户看得见的 active 记忆
// 逐条补到这个空间（两类都算：他自己的 scope='user' 行，加上他可见的每个项目里的
// scope='workspace' 行）。
//
// 键是 reembed:<租户>:<用户>:<空间>。同一条已经在排队就不重复登记。
func (s *Service) RegisterReembedJob(ctx context.Context, tenantID, userID, spaceID string) error {
	return s.RegisterReembedJobTx(ctx, s.db, tenantID, userID, spaceID)
}

// RegisterReembedJobTx 是登记写口的本体（可以跑在调用方的事务里）。
func (s *Service) RegisterReembedJobTx(ctx context.Context, db *gorm.DB, tenantID, userID, spaceID string) error {
	if db == nil {
		db = s.db
	}
	if tenantID == "" || userID == "" || spaceID == "" {
		return nil
	}
	dedup := "reembed:" + tenantID + ":" + userID + ":" + spaceID
	return s.registerVectorJob(ctx, db, MemoryJobSpec{
		TenantID: tenantID,
		UserID:   userID,
		Kind:     MemoryJobKindReembed,
		TargetID: spaceID,
	}, dedup)
}

// registerVectorJob 登记一条向量任务，按旧行状态决定要不要重置。
//
// 与现有三种任务**分开**：现有三种走 RegisterMemoryJobTx（ON CONFLICT DO NOTHING，
// 重复登记是空操作），这里要多一条「failed 的重置成 pending」——
// 否则一条向量失败一次，那个键再登记也是空操作，这条向量永远补不回来。
func (s *Service) registerVectorJob(ctx context.Context, db *gorm.DB, spec MemoryJobSpec, dedup string) error {
	if spec.TenantID == "" {
		spec.TenantID = s.cfg.TenantID
		if spec.TenantID == "" {
			spec.TenantID = "default"
		}
	}
	id, err := memoryRowID("mj_")
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	res := db.WithContext(ctx).Exec(
		`INSERT INTO memory_jobs (id, run_id, session_id, tenant_id, user_id, workspace,
		    kind, target_id, target_layer, quote, source_seq, trace_parent, status, attempts,
		    next_attempt_at, claim_epoch, dedup_key, last_error, created_at, updated_at)
		  VALUES (?, '', '', ?, ?, '', ?, ?, NULL, '', 0, '', 'pending', 0, ?, 0, ?, '', ?, ?)
		  ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING`,
		id, spec.TenantID, spec.UserID, spec.Kind, spec.TargetID, now, dedup, now, now)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 1 {
		// 新登记的一行。
		return nil
	}
	// 已经有同一键的一行：按它的状态决定动不动。
	var old struct {
		ID     string
		Status string
	}
	if err := db.WithContext(ctx).Raw(
		`SELECT id, status FROM memory_jobs WHERE dedup_key = ?`, dedup).Scan(&old).Error; err != nil {
		return err
	}
	if old.ID == "" {
		return nil
	}
	switch old.Status {
	case MemoryJobStatusFailed:
		// 重置成 pending：尝试次数归零、下次可捡时间是现在、清掉上次错误。
		return db.WithContext(ctx).Exec(
			`UPDATE memory_jobs SET status = 'pending', attempts = 0, next_attempt_at = ?,
			        lease_until = NULL, last_error = '', updated_at = ?
			  WHERE id = ? AND status = 'failed'`, now, now, old.ID).Error
	default:
		// done / pending / running：不动。
		return nil
	}
}

// ── 任务处理 ─────────────────────────────────────────────────────────────────

// processEmbedJob 处理一条 embed 任务：给一条记忆在某个空间补一份向量。
//
// 这位用户已经不配 embedding、或者算出来的空间和任务记的不一样（他换了模型）→
// 任务直接完成、不写向量（向量不会悄悄落进别的空间）。
// 写进空间表的向量维度和表不一致时数据库直接拒绝，任务记失败。
func (s *Service) processEmbedJob(ctx context.Context, job *MemoryJob) error {
	if job == nil || job.TargetID == "" {
		return errors.New("embed 任务没有目标")
	}
	spaceID := spaceIDFromEmbedKey(job.DedupKey)
	if spaceID == "" {
		return errors.New("embed 任务的键里没有空间号")
	}
	var item MemoryItem
	if err := s.db.WithContext(ctx).Raw(
		`SELECT id, tenant_id, user_id, content, quote, state FROM memory_items WHERE id = ?`,
		job.TargetID).Scan(&item).Error; err != nil {
		return err
	}
	if item.ID == "" {
		// 记忆没了（删了 / 项目删了）：不用补。
		return nil
	}
	if item.State != MemoryStateActive {
		// 不是 active 的行不补（离开 active 的向量会被删掉）。
		return nil
	}
	emb, ident, ok, err := s.userEmbedderFor(ctx, item.TenantID, item.UserID)
	if err != nil {
		return err
	}
	if !ok {
		// 这位用户已经不配 embedding 了：任务直接完成，不写向量。
		return nil
	}
	if modelconfig.SpaceID(ident.Ref, ident.BaseURL) != spaceID {
		// 他换了模型：任务记的那个空间已经不属于他了，直接完成。
		return nil
	}
	text := item.Content
	if text == "" {
		return nil
	}
	vecs, err := s.embedTexts(ctx, emb, embedCall{
		TenantID: item.TenantID,
		UserID:   item.UserID,
		Ident:    ident,
	}, []string{text}, "memory_job", job.ID)
	if err != nil {
		return err
	}
	if len(vecs) == 0 || len(vecs[0]) == 0 {
		return errors.New("embedding 返回了空向量")
	}
	dim := emb.Dim()
	if dim <= 0 {
		dim = ident.Dim
	}
	if dim <= 0 {
		return errors.New("向量维度未知（embedding 客户端没有锁定维度）")
	}
	if err := s.ensureSpace(ctx, spaceID, ident.Ref, ident.BaseURL, dim); err != nil {
		return err
	}
	return s.deps.Index.Put(ctx, spaceID, []VectorRow{{ItemID: item.ID, Vector: vecs[0]}})
}

// processReembedJob 处理一条 reembed 任务：把这位用户看得见的 active 记忆
// 逐条登记成 embed 任务（在这个空间还没有向量的那些）。
//
// 项目域也算：他自己 scope='user' 的行 + 他可见的每个项目里的 scope='workspace' 行
// （项目清单问 Deps.Workspaces）。
func (s *Service) processReembedJob(ctx context.Context, job *MemoryJob) error {
	if job == nil || job.TargetID == "" {
		return errors.New("reembed 任务没有目标空间")
	}
	spaceID := job.TargetID
	items, err := s.reembedTargets(ctx, job.TenantID, job.UserID, spaceID)
	if err != nil {
		return err
	}
	for _, id := range items {
		if err := s.RegisterEmbedJob(ctx, job.TenantID, job.UserID, id, spaceID); err != nil {
			return err
		}
	}
	log.Printf("memory vector: 补算任务 job=%s 空间=%s 登记了 %d 条 embed", job.ID, spaceID, len(items))
	return nil
}

// reembedTargets 列这位用户看得见、在这个空间还没有向量的 active 记忆 id。
func (s *Service) reembedTargets(ctx context.Context, tenantID, userID, spaceID string) ([]string, error) {
	table, err := spaceTableName(spaceID)
	if err != nil {
		return nil, err
	}
	notIn := `m.id NOT IN (SELECT memory_item_id FROM ` + s.tbl(table) + `)`
	var ids []string
	// ① 用户域：跟这个人走，跨项目可见。
	if err := s.db.WithContext(ctx).Raw(
		`SELECT m.id FROM recall_items m
		  WHERE m.tenant_id = ? AND m.scope = 'user' AND m.user_id = ?
		    AND m.state = 'active' AND (m.expires_at IS NULL OR m.expires_at > now())
		    AND `+notIn+`
		  ORDER BY m.created_at, m.id`, tenantID, userID).Scan(&ids).Error; err != nil {
		return nil, err
	}
	// ② 项目域：他可见的每个项目里的 workspace 行。
	workspaces := []string{}
	if s.deps.Workspaces != nil {
		ws, err := s.deps.Workspaces(ctx, tenantID, userID)
		if err != nil {
			return nil, err
		}
		workspaces = ws
	}
	for _, ws := range workspaces {
		if strings.TrimSpace(ws) == "" {
			continue
		}
		var wsIDs []string
		if err := s.db.WithContext(ctx).Raw(
			`SELECT m.id FROM recall_items m
			  WHERE m.tenant_id = ? AND m.scope = 'workspace' AND m.workspace = ?
			    AND m.state = 'active' AND (m.expires_at IS NULL OR m.expires_at > now())
			    AND `+notIn+`
			  ORDER BY m.created_at, m.id`, tenantID, ws).Scan(&wsIDs).Error; err != nil {
			return nil, err
		}
		ids = append(ids, wsIDs...)
	}
	return ids, nil
}

// ── 写入时的登记 ─────────────────────────────────────────────────────────────

// registerEmbedJobsForWrite 在**写记忆的同一笔事务里**登记补算任务。
//
// 场景（施工包 M6 §「什么时候补向量」）：
//   - 写一条 scope='user' 的记忆 → 只给这条的主人在用的那个空间；
//   - 写一条 scope='workspace' 的记忆 → 触发这次写入的人的空间 ∪ 组织级 embedding 的空间
//     ∪ 本租户里每一位自己填了 embedding 的成员的空间（去重；超过 32 个空间就只补前 32 个
//     并记一条警告）。
func (s *Service) registerEmbedJobsForWrite(ctx context.Context, tx *gorm.DB, item MemoryItem) {
	if s == nil || s.deps.Index == nil || s.deps.Embedder == nil {
		return
	}
	if item.ID == "" || item.UserID == "" {
		return
	}
	if item.Scope != MemoryScopeUser && item.Scope != MemoryScopeWorkspace {
		return
	}
	spaces, err := s.spacesForWrite(ctx, item)
	if err != nil {
		log.Printf("memory vector: 算该补哪些空间失败（记忆 %s）：%v", item.ID, err)
		return
	}
	if len(spaces) == 0 {
		return
	}
	if len(spaces) > memoryVectorMaxSpacesPerWrite {
		log.Printf("memory vector: 记忆 %s 要补 %d 个空间，只补前 %d 个（上限 %d）",
			item.ID, len(spaces), memoryVectorMaxSpacesPerWrite, memoryVectorMaxSpacesPerWrite)
		spaces = spaces[:memoryVectorMaxSpacesPerWrite]
	}
	for _, sp := range spaces {
		if err := s.RegisterEmbedJobTx(ctx, tx, item.TenantID, item.UserID, item.ID, sp.SpaceID); err != nil {
			log.Printf("memory vector: 登记 embed 任务失败（记忆 %s 空间 %s）：%v", item.ID, sp.SpaceID, err)
		}
	}
}

// spacesForWrite 算这条记忆要补哪些空间。
func (s *Service) spacesForWrite(ctx context.Context, item MemoryItem) ([]SpaceInfo, error) {
	seen := map[string]bool{}
	var out []SpaceInfo
	add := func(sp SpaceInfo) {
		if sp.SpaceID == "" || seen[sp.SpaceID] {
			return
		}
		seen[sp.SpaceID] = true
		out = append(out, sp)
	}
	// ① 主人在用的那个空间（用户域与项目域都要）。
	if emb, ident, ok, err := s.deps.Embedder(ctx, item.TenantID, item.UserID); err != nil {
		return nil, err
	} else if ok && emb != nil {
		add(SpaceInfo{SpaceID: modelconfig.SpaceID(ident.Ref, ident.BaseURL), Ref: ident.Ref, BaseURL: ident.BaseURL, Dim: ident.Dim})
	}
	// ② 项目域：这个租户里正在用 embedding 的每个空间（触发者自己的已在 ① 里）。
	if item.Scope == MemoryScopeWorkspace && s.deps.Spaces != nil {
		spaces, err := s.deps.Spaces.EmbeddingSpaces(ctx, item.TenantID, item.UserID)
		if err != nil {
			return nil, err
		}
		for _, sp := range spaces {
			add(sp)
		}
	}
	return out, nil
}

// ── embedding 调用与调用日志 ─────────────────────────────────────────────────

// embedCall 是这一次 embedding 调用的身份：谁调的、哪个模型、哪一级配置。
//
// 级别与指纹由**宿主**在递 EmbeddingIdentity 的时候一并给上（内核自己不知道）。
type embedCall struct {
	TenantID string
	UserID   string
	Ident    EmbeddingIdentity
}

// embedTexts 调一次 embedding 客户端，并把这一次调用记进 Deps.Calls（M7 的出口）。
//
// 记的是**每一次** EmbedBatch：用途 embedding、来源 origin、任务 id jobID、
// 输入 token 用 len(文本)/2 的估算值（向量接口一般不回 token 用量）、耗时、成败。
//
// call 里带着「谁调的、用的哪一级配置、哪把密钥的指纹」——这三样只有宿主知道，
// 宿主在递 EmbeddingIdentity 时一并给上。
func (s *Service) embedTexts(ctx context.Context, emb EmbeddingClient, call embedCall, texts []string, origin, jobID string) ([][]float32, error) {
	if emb == nil {
		return nil, errors.New("embedding 客户端没有装配")
	}
	start := time.Now()
	vecs, err := emb.EmbedBatch(ctx, texts)
	s.recordModelCall(ModelCall{
		TenantID:     call.TenantID,
		UserID:       call.UserID,
		Purpose:      "embedding",
		Origin:       origin,
		Ref:          call.Ident.Ref,
		KeyFP:        call.Ident.KeyFP,
		Level:        call.Ident.Level,
		JobID:        jobID,
		PromptTokens: estimateEmbedTokens(texts),
		DurationMS:   int(time.Since(start).Milliseconds()),
		OK:           err == nil,
		ErrCode:      embedErrCode(err),
	})
	return vecs, err
}

// recordModelCall 把一次模型调用交给 Deps.Calls。nil = 不记（测试与 durable 形态）。
func (s *Service) recordModelCall(call ModelCall) {
	if s == nil || s.deps.Calls == nil {
		return
	}
	s.deps.Calls(call)
}

// estimateEmbedTokens 是输入 token 的**估算值**：每条文本 len(文本)/2。
// 向量接口一般不回 token 用量——这是估算，调用日志里注明。
func estimateEmbedTokens(texts []string) int {
	total := 0
	for _, t := range texts {
		total += len(t) / 2
	}
	return total
}

// embedErrCode 把错误归成短词（不把原始错误文案塞进日志表）。
func embedErrCode(err error) string {
	if err == nil {
		return ""
	}
	var ee *EmbedError
	if errors.As(err, &ee) && ee != nil {
		return ee.Class
	}
	return "embedding_error"
}

// spaceIDFromEmbedKey 从 embed 任务的键里取空间号：embed:<记忆id>:<空间>。
func spaceIDFromEmbedKey(dedup *string) string {
	if dedup == nil {
		return ""
	}
	key := *dedup
	if !strings.HasPrefix(key, "embed:") {
		return ""
	}
	i := strings.LastIndex(key, ":")
	if i < 0 || i+1 >= len(key) {
		return ""
	}
	return key[i+1:]
}

// userEmbedderFor 取某位用户此刻生效的 embedding 客户端（不依赖 ctx 里的身份）。
func (s *Service) userEmbedderFor(ctx context.Context, tenantID, userID string) (EmbeddingClient, EmbeddingIdentity, bool, error) {
	if s == nil || s.deps.Index == nil || s.deps.Embedder == nil {
		return nil, EmbeddingIdentity{}, false, nil
	}
	if tenantID == "" || userID == "" {
		return nil, EmbeddingIdentity{}, false, nil
	}
	emb, ident, ok, err := s.deps.Embedder(ctx, tenantID, userID)
	if err != nil {
		return nil, EmbeddingIdentity{}, false, err
	}
	if !ok || emb == nil {
		return nil, EmbeddingIdentity{}, false, nil
	}
	return emb, ident, true, nil
}
