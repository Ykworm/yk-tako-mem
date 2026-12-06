package memory

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
)

// 本文件是 pipeline 记忆的**数据层核心**（doc/65 §4.1–§4.3）：
//
//   - 可见性谓词：统一一处（memoryVisibilitySQL），普通查询不许各自散落 workspace 条件。
//   - 读口：只打视图（resident_notes / recall_items），不许直接查基表挑 layer。
//   - 写口：统一 Store 方法（WriteMemoryItems / Supersede / Remove / Archive），
//     状态只进不复活，历史行的 content/quote 不原地改。
//   - 证据时间：按 source_run_id + source_seq 查 runlog_entries.created_at，
//     **不取 runs.finished_at**（inrun 写入时 run 尚未完成；并发 run 的完成顺序
//     也不等于用户说话顺序，doc/65 §4.2）。
//   - 索引与视图：EnsureMemoryIndexes 在启动装配期建（main.go 调用）。
//
// 写口的生产调用方是 pipeline 抽取器（memory_pipeline.go 的 applyActions）。

// memoryVisibilitySQL 是可见性谓词的**唯一出处**（doc/65 §0）：
//
//	tenant_id = :tenant AND ((scope = 'user' AND user_id = :user)
//	                      OR (scope = 'workspace' AND workspace = :workspace))
//
// :workspace 取 WorkspaceRef.WorkspaceID（**项目 id**，不是引擎工作区根路径）。
// scope='user' 的行跨项目可见（只按 user_id 判），scope='workspace' 的行只在本项目可见。
//
// 返回的 SQL 片段带三个占位符，参数顺序固定：tenant、user、workspace。
func memoryVisibilitySQL() string {
	return `(tenant_id = ? AND ((scope = 'user' AND user_id = ?) OR (scope = 'workspace' AND workspace = ?)))`
}

// memoryVisibilityArgs 按 principal 与工作区取出可见性谓词的三个参数。
// 没有身份（单测/旧路径）时 tenant/user 为空串——上层据此决定是否加过滤。
// memoryVisibilityArgs 已收进 memoryService.visibilityIDs（走 deps.Identity）。

// ListVisibleMemoryItems 是**应用读口**：按层读视图（resident_notes / recall_items），
// 只返回 state='active' 且未过期的行，按 created_at DESC、id DESC 排序。
//
// layer 取 "resident" 或 "recall"；空值 = 两层都读（UNION ALL，一次查询）。
// 可见性谓词统一走 memoryVisibilitySQL——普通查询不许自己写 workspace 条件。
//
// 常驻段渲染（notes.go 的 renderResidentMemorySnapshot）与 BM25 召回都以它为入口。
func (s *Service) ListVisibleMemoryItems(ctx context.Context, layer string, limit int) ([]MemoryItem, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	tenantID, userID, workspaceID := s.visibilityIDs(ctx)
	vis := memoryVisibilitySQL()

	// 两层各打自己的视图；WHERE 片段对两层一样，只拼一次。
	const activeClause = ` AND state = 'active' AND (expires_at IS NULL OR expires_at > now())`
	orderBy := ` ORDER BY created_at DESC, id DESC LIMIT ?`

	switch layer {
	case MemoryLayerResident:
		var rows []MemoryItem
		err := s.db.WithContext(ctx).Raw(
			`SELECT * FROM resident_notes WHERE `+vis+activeClause+orderBy,
			tenantID, userID, workspaceID, limit).Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		return rows, nil
	case MemoryLayerRecall:
		var rows []MemoryItem
		err := s.db.WithContext(ctx).Raw(
			`SELECT * FROM recall_items WHERE `+vis+activeClause+orderBy,
			tenantID, userID, workspaceID, limit).Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		return rows, nil
	default:
		// 两层都要：UNION ALL 一次查完，排序在合并后做。
		var rows []MemoryItem
		err := s.db.WithContext(ctx).Raw(
			`SELECT * FROM (
			   SELECT * FROM resident_notes WHERE `+vis+activeClause+`
			   UNION ALL
			   SELECT * FROM recall_items WHERE `+vis+activeClause+`
			 ) m ORDER BY created_at DESC, id DESC LIMIT ?`,
			tenantID, userID, workspaceID, tenantID, userID, workspaceID, limit).Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		return rows, nil
	}
}

type DiagnosticFilter struct {
	Layer string
	Scope string
	State string
}

func (s *Service) ListWorkspaceMemoryItems(
	ctx context.Context,
	tenantID, userID string,
	workspaceID string,
	filter DiagnosticFilter,
	limit, offset int,
) ([]MemoryItem, int64, error) {
	if s.markdownMode() {
		return nil, 0, ErrMemoryModeUnsupported
	}
	from := `SELECT * FROM resident_notes UNION ALL SELECT * FROM recall_items`
	if filter.Layer == MemoryLayerResident {
		from = `SELECT * FROM resident_notes`
	} else if filter.Layer == MemoryLayerRecall {
		from = `SELECT * FROM recall_items`
	}
	where := memoryVisibilitySQL()
	args := []any{tenantID, userID, workspaceID}
	if filter.State == "" || filter.State == MemoryStateActive {
		where += ` AND state = 'active' AND (expires_at IS NULL OR expires_at > now())`
	} else {
		where += ` AND state = ?`
		args = append(args, filter.State)
	}
	if filter.Scope != "" && filter.Scope != "all" {
		where += ` AND scope = ?`
		args = append(args, filter.Scope)
	}
	var items []MemoryItem
	var total int64
	// 列表与 total 使用同一快照，避免翻页期间新增或状态变化让两段读数对不上。
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT COUNT(*) FROM (`+from+`) m WHERE `+where, args...).Scan(&total).Error; err != nil {
			return err
		}
		pageArgs := append(append([]any{}, args...), limit, offset)
		return tx.Raw(
			`SELECT * FROM (`+from+`) m WHERE `+where+
				` ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?`,
			pageArgs...,
		).Scan(&items).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if items == nil {
		items = []MemoryItem{}
	}
	return items, total, err
}

// MemoryWriteResult 是一次写入的结果：落库条数、被拒条数与写进去的 id（按写入序）。
type MemoryWriteResult struct {
	Written  int
	Rejected int
	IDs      []string
}

// WriteMemoryItems 是记忆行的**写入口**（抽取器与工具写入都走这里；写基表，不打视图）。
//
// 规则（doc/65 §4.2/§4.3）：
//   - 不变量 3（doc/65 §4.3 收窄版）：**禁物理删、禁就地改正文**——改口插新行并建立
//     superseded_by 指针，删除写 state=removed 留痕；state 列迁移不算改写；
//   - **不做正文去重**：真实的 A→B→A 改口必须能产生新历史行；
//   - 初始 state='active'，created_at/updated_at 取提交时间；
//   - left_active_at 此刻为空——它只在**首次**离开 active 时写一次。
//
// 入库前两道机械闸（都不依赖模型判断）：
//   - PII（doc/41 §3.2）：密钥类（api_key / secret）**整条拒收**，证件类打码后入库；
//   - 隐形字符与上下文块标记：记忆正文会被注入模型提示，含零宽字符或
//     <memory-context> 标记的行一律拒收（不让记忆块伪造边界）。
func (s *Service) WriteMemoryItems(ctx context.Context, items []MemoryItem) (MemoryWriteResult, error) {
	var res MemoryWriteResult
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		res, err = s.writeMemoryItemsWith(ctx, tx, items)
		return err
	})
	if err != nil {
		return res, err
	}
	return res, nil
}

// writeMemoryItemsWith 是写口的本体（**可以跑在调用方的事务里**）。
//
// 抽取器的 writeMemory 事务要把「写新行 + 把旧行标 superseded + 记批次」放在**同一笔事务**里
// （doc/65 §4.8：批内动作全部成功或全部回滚），所以写口要能接受外部事务句柄。
func (s *Service) writeMemoryItemsWith(ctx context.Context, tx *gorm.DB, items []MemoryItem) (MemoryWriteResult, error) {
	var res MemoryWriteResult
	{
		for _, item := range items {
			if scanMemoryInvisible(item.Content) != "" || scanMemoryInvisible(item.Quote) != "" {
				res.Rejected++
				continue
			}
			if strings.Contains(item.Content, "<memory-context") || strings.Contains(item.Content, "</memory-context") ||
				strings.Contains(item.Content, "<dialogue-context") {
				res.Rejected++
				continue
			}
			masked, hits := memoryMaskPII(item.Content)
			if memoryHasSecretPII(hits) {
				res.Rejected++
				continue
			}
			item.Content = masked
			if item.Quote != "" {
				qmasked, qhits := memoryMaskPII(item.Quote)
				if memoryHasSecretPII(qhits) {
					res.Rejected++
					continue
				}
				item.Quote = qmasked
			}
			if item.ID == "" {
				id, err := memoryRowID("mem_")
				if err != nil {
					return res, err
				}
				item.ID = id
			}
			if item.State == "" {
				item.State = MemoryStateActive
			}
			if item.Layer == "" {
				item.Layer = MemoryLayerRecall
			}
			if item.Scope == "" {
				item.Scope = MemoryScopeUser
			}
			if item.Source == "" {
				item.Source = MemorySourceExtracted
			}
			now := time.Now()
			if item.CreatedAt.IsZero() {
				item.CreatedAt = now
			}
			item.UpdatedAt = now
			if err := tx.Create(&item).Error; err != nil {
				return res, err
			}
			res.Written++
			res.IDs = append(res.IDs, item.ID)
			// 向量臂开着时：在**同一笔事务里**登记补算任务（登记不成就一起回滚）。
			s.registerEmbedJobsForWrite(ctx, tx, item)
		}
	}
	return res, nil
}

// SupersedeMemoryItem 把一行 active 记忆标成 superseded，并指向替代它的新行。
//
// 只进不复活：只有 state='active' 的行能被改；已经 superseded/removed/archived 的行不动。
// left_active_at 只在这里写一次（COALESCE：已写过的不覆盖）。
// source='user' 的行**不**被程序整理替代（doc/65 §4.2）：这类行由用户自己改口，
// 程序不得合并它——所以这里对 source='user' 不生效（0 行受影响）。
func (s *Service) SupersedeMemoryItem(ctx context.Context, id, supersededBy string) error {
	res := s.db.WithContext(ctx).Exec(
		`UPDATE memory_items
		    SET state = 'superseded', superseded_by = ?,
		        left_active_at = COALESCE(left_active_at, now()), updated_at = now()
		  WHERE id = ? AND state = 'active' AND source <> 'user'`,
		supersededBy, id)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected > 0 {
		s.deleteVectorsForItem(ctx, nil, id)
	}
	return nil
}

// RemoveMemoryItem 把一行 active 记忆标成 removed（用户明确删除）。
//
// removed_at 只服务用户明确删除这一条路径；left_active_at 与别处一样只写一次。
// source='user' 的行**可以**被删——用户自己说要删，程序不拦。
func (s *Service) RemoveMemoryItem(ctx context.Context, id string) error {
	res := s.db.WithContext(ctx).Exec(
		`UPDATE memory_items
		    SET state = 'removed', removed_at = now(),
		        left_active_at = COALESCE(left_active_at, now()), updated_at = now()
		  WHERE id = ? AND state = 'active'`,
		id)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected > 0 {
		s.deleteVectorsForItem(ctx, nil, id)
	}
	return nil
}

// MemoryDeleteSkip 是批量删除里被跳过的一条：ID 与原因（只有 not_found；
// not_active 随 2026-12-03「全状态可删」退役）。
type MemoryDeleteSkip struct {
	ID     string
	Reason string
}

// 批量删除的 skip 词表（机器真源，只有这一个值）：
//
//	not_found  id 不在可见范围（不存在、他人 user 记忆、其他项目、其他租户）——
//	           **不可见一律 not_found，不区分原因，不暴露存在性**。
//	           （2026-12-03 用户拍定「所有状态的都可以删除」：可见即删，不分状态，
//	           原先的 not_active 跳过分支随之退役。）
const MemoryDeleteSkipNotFound = "not_found"

// RemoveVisibleMemoryItems 批量**物理删除**可见的记忆行——**所有状态都删**
// （active／superseded／archived／removed 一视同仁；2026-12-03 用户两次拍定：
// 先「删除所选要做真的 remove」不走墓碑，再「所有状态的都可以删除」。语义真源 doc/102 §4.1）。
//
// 语义：
//   - ids 去重保序（空串跳过）；deleted 与 skipped 各自按去重后的请求序排列；
//   - 可见性谓词复用 memoryVisibilitySQL（tenant + 本人 user 记忆跨项目 + 本项目 workspace 记忆）；
//     看不见的 id 一律回 not_found，不区分「不存在」与「别人的」，不暴露存在性；
//   - 单事务：先 SELECT 可见 id 集合，再 DELETE ... WHERE id IN (可见集合)；
//   - 行删了就是删了：没有 removed_at 留痕，任何状态视图都不再出现这些行。
//     代价是墓碑抑制随之消失——若同事实的在途抽取 job 尚未收口，可能把该事实重新写回；
//     本口只服务 dev 观测与清测试垃圾，可接受（doc/102 §4.1 如实记了这条边界）。
//
// markdown 模式返回 ErrMemoryModeUnsupported（防御；handler 已先挡）。
func (s *Service) RemoveVisibleMemoryItems(ctx context.Context, tenantID, userID, workspaceID string, ids []string) ([]string, []MemoryDeleteSkip, error) {
	deleted := []string{}
	skipped := []MemoryDeleteSkip{}
	if s.markdownMode() {
		return deleted, skipped, ErrMemoryModeUnsupported
	}
	seen := make(map[string]struct{}, len(ids))
	unique := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return deleted, skipped, nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(unique)), ",")
	vis := memoryVisibilitySQL()
	visibleByID := make(map[string]struct{}, len(unique))
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []struct {
			ID string
		}
		args := make([]any, 0, 3+len(unique))
		args = append(args, tenantID, userID, workspaceID)
		for _, id := range unique {
			args = append(args, id)
		}
		if err := tx.Raw(
			`SELECT id FROM memory_items WHERE `+vis+` AND id IN (`+placeholders+`)`,
			args...).Scan(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			visibleByID[row.ID] = struct{}{}
		}
		if len(visibleByID) == 0 {
			return nil
		}
		delPlaceholders := strings.TrimSuffix(strings.Repeat("?,", len(visibleByID)), ",")
		delArgs := make([]any, 0, len(visibleByID))
		for id := range visibleByID {
			delArgs = append(delArgs, id)
		}
		return tx.Exec(
			`DELETE FROM memory_items WHERE id IN (`+delPlaceholders+`)`,
			delArgs...).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, nil, err
	}
	for _, id := range unique {
		if _, visible := visibleByID[id]; visible {
			deleted = append(deleted, id)
		} else {
			skipped = append(skipped, MemoryDeleteSkip{ID: id, Reason: MemoryDeleteSkipNotFound})
		}
	}
	return deleted, skipped, nil
}

// ClearMemoryForPrincipal 物理清空当前身份下的记忆行（评测／remember 题间隔离）。
//
//   - workspaceID 非空：删 scope=user（该用户跨项目）+ scope=workspace（该项目）的全部状态行；
//     并删同租户／用户且 workspace 匹配的 memory_jobs，避免在途 postrun 写回。
//   - workspaceID 空：删该租户下该用户的全部 memory_items，以及其全部 memory_jobs。
//
// markdown 模式返回 ErrMemoryModeUnsupported。不碰别的用户、不碰 runlog／sessions。
func (s *Service) ClearMemoryForPrincipal(ctx context.Context, tenantID, userID, workspaceID string) (itemsDeleted, jobsDeleted int64, err error) {
	if s.markdownMode() {
		return 0, 0, ErrMemoryModeUnsupported
	}
	tenantID = strings.TrimSpace(tenantID)
	userID = strings.TrimSpace(userID)
	workspaceID = strings.TrimSpace(workspaceID)
	if tenantID == "" || userID == "" {
		return 0, 0, fmt.Errorf("缺租户或用户")
	}
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var res *gorm.DB
		if workspaceID == "" {
			res = tx.Exec(
				`DELETE FROM memory_items WHERE tenant_id = ? AND user_id = ?`,
				tenantID, userID)
		} else {
			res = tx.Exec(
				`DELETE FROM memory_items WHERE tenant_id = ? AND user_id = ? AND (
					scope = ? OR (scope = ? AND workspace = ?)
				)`,
				tenantID, userID, MemoryScopeUser, MemoryScopeWorkspace, workspaceID)
		}
		if res.Error != nil {
			return res.Error
		}
		itemsDeleted = res.RowsAffected

		if workspaceID == "" {
			res = tx.Exec(
				`DELETE FROM memory_jobs WHERE tenant_id = ? AND user_id = ?`,
				tenantID, userID)
		} else {
			res = tx.Exec(
				`DELETE FROM memory_jobs WHERE tenant_id = ? AND user_id = ? AND workspace = ?`,
				tenantID, userID, workspaceID)
		}
		if res.Error != nil {
			return res.Error
		}
		jobsDeleted = res.RowsAffected
		return nil
	})
	return itemsDeleted, jobsDeleted, err
}

// ArchiveMemoryItem 把一行 active 记忆标成 archived（过期或程序整理退场）。
//
// 同样只进不复活；source='user' 的行不被程序整理淘汰（同 SupersedeMemoryItem）。
func (s *Service) ArchiveMemoryItem(ctx context.Context, id string) error {
	res := s.db.WithContext(ctx).Exec(
		`UPDATE memory_items
		    SET state = 'archived',
		        left_active_at = COALESCE(left_active_at, now()), updated_at = now()
		  WHERE id = ? AND state = 'active' AND source <> 'user'`,
		id)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected > 0 {
		s.deleteVectorsForItem(ctx, nil, id)
	}
	return nil
}

// MemoryEvidenceTime 查一条记忆的**证据时间**：source_run_id + source_seq
// 对应的 runlog_entries.created_at。
//
// 不取 runs.finished_at：inrun 写入时来源 run 还没完成（finished_at 为空），
// 且并发 run 的完成顺序不等于用户说话顺序。同一 run 内用 source_seq 排序。
//
// 查不到行时返回零值与 false——调用方据此退回 created_at（提交时间），
// 但那只能当兜底，不能反推「哪句话先说」。
func (s *Service) MemoryEvidenceTime(ctx context.Context, sourceRunID RunID, sourceSeq int64) (time.Time, bool, error) {
	if s == nil || s.deps.Runlog == nil {
		return time.Time{}, false, nil
	}
	return s.deps.Runlog.EvidenceTime(ctx, s.db.WithContext(ctx), sourceRunID, sourceSeq)
}

// memoryEvidenceTimeDB 是 MemoryEvidenceTime 的**事务内版本**：写事务里的证据新旧
// 校验必须与行变化同快照（db 传事务句柄或 *gorm.DB 均可）。
func (e *memoryExtractor) evidenceAt(ctx context.Context, db *gorm.DB, runID RunID, seq int64) (time.Time, bool, error) {
	if e == nil || e.store == nil || e.store.deps.Runlog == nil || runID == "" || seq <= 0 {
		return time.Time{}, false, nil
	}
	return e.store.deps.Runlog.EvidenceTime(ctx, db, runID, seq)
}

// CompareMemoryEvidence 比较两行记忆的**证据先后**：返回 1 表示 a 比 b 新，-1 表示 b 更新，
// 0 表示无法判断（证据缺失或同一时刻）。
//
// 判据是证据时间（runlog_entries.created_at），**不是提交时间 created_at**：
// 并发 run 的完成顺序不等于用户说话顺序（doc/65 §4.2）。
// 同一 run 内用 source_seq 排序。证据缺失时退回提交时间并按 id 兜底——
// 那是兜底，不是「谁先说」的结论。
func (s *Service) CompareMemoryEvidence(ctx context.Context, a, b MemoryItem) (int, error) {
	at, aok, err := s.MemoryEvidenceTime(ctx, a.SourceRunID, a.SourceSeq)
	if err != nil {
		return 0, err
	}
	bt, bok, err := s.MemoryEvidenceTime(ctx, b.SourceRunID, b.SourceSeq)
	if err != nil {
		return 0, err
	}
	switch {
	case aok && bok:
		if at.After(bt) {
			return 1, nil
		}
		if bt.After(at) {
			return -1, nil
		}
		if a.SourceRunID == b.SourceRunID && a.SourceSeq != b.SourceSeq {
			if a.SourceSeq > b.SourceSeq {
				return 1, nil
			}
			return -1, nil
		}
		return 0, nil
	case aok != bok:
		// 只有一边有证据：有证据的那边更可信（它的说话时刻是实证的）。
		if aok {
			return 1, nil
		}
		return -1, nil
	default:
		// 两边都没证据：退回提交时间，再按 id 兜底。
		if a.CreatedAt.After(b.CreatedAt) {
			return 1, nil
		}
		if b.CreatedAt.After(a.CreatedAt) {
			return -1, nil
		}
		if a.ID > b.ID {
			return 1, nil
		}
		if a.ID < b.ID {
			return -1, nil
		}
		return 0, nil
	}
}

// MemoryJobSpec 是登记一条记忆任务的入参（EndRun 与 memory 工具派工共用）。
type MemoryJobSpec struct {
	RunID       RunID
	SessionID   SessionID
	TenantID    string
	UserID      string
	Workspace   string
	Kind        string  // inrun | postrun | tidy
	TargetLayer string  // resident | recall（postrun 固定 recall，tidy 可空）
	Quote       string  // 用户原话
	SourceSeq   int64   // 原话在 runlog 里的 seq
	TraceParent string  // trace 透传串
	DedupKey    *string // 幂等键（可空；同键重复登记复用同一行）
	// TargetID 是向量任务的**目标**：embed 任务 = 记忆 id；reembed 任务 = 空间号。
	// 旧的三种任务不用它（留空串）——它们的行为一个字不变。
	TargetID string
}

// RegisterMemoryJob 登记一条记忆任务（memory_jobs 写口）。
//
// dedup_key 可空、唯一：同一 dedup_key 重复登记返回**已有的 job id**（不新增行），
// 调用方据此判定「这单已经登记过了」。dedup_key 为空时每次都新登记一行。
//
// kind 取 inrun / postrun / tidy；target_layer 只对 inrun 有意义
// （postrun 固定 recall，tidy 不晋升层）。
func (s *Service) RegisterMemoryJob(ctx context.Context, spec MemoryJobSpec) (string, error) {
	return s.RegisterMemoryJobTx(ctx, s.db, spec)
}

// RegisterMemoryJobTx 是登记写口的本体。db 可以是**事务句柄**——EndRun 的 postrun 登记
// 要求「与 run 定稿同一笔事务」（doc/65 §4.5：run 定稿 ⇒ 待抽任务一定存在；
// 进程在 COMMIT 后崩溃也有补偿线索），所以那里不能走独立连接。
func (s *Service) RegisterMemoryJobTx(ctx context.Context, db *gorm.DB, spec MemoryJobSpec) (string, error) {
	if spec.TenantID == "" {
		spec.TenantID = s.cfg.TenantID
		if spec.TenantID == "" {
			spec.TenantID = "default"
		}
	}
	job := MemoryJob{
		RunID:       spec.RunID,
		SessionID:   spec.SessionID,
		TenantID:    spec.TenantID,
		UserID:      spec.UserID,
		Workspace:   spec.Workspace,
		Kind:        spec.Kind,
		Quote:       spec.Quote,
		SourceSeq:   spec.SourceSeq,
		TraceParent: spec.TraceParent,
		DedupKey:    spec.DedupKey,
	}
	if spec.TargetLayer != "" {
		tl := spec.TargetLayer
		job.TargetLayer = &tl
	}
	if job.ID == "" {
		id, err := memoryRowID("mj_")
		if err != nil {
			return "", err
		}
		job.ID = id
	}
	if job.Status == "" {
		job.Status = MemoryJobStatusPending
	}
	if job.Kind == "" {
		job.Kind = MemoryJobKindPostrun
	}
	if job.NextAttemptAt.IsZero() {
		job.NextAttemptAt = time.Now()
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = time.Now()
	}
	job.UpdatedAt = job.CreatedAt

	// dedup_key 有值时走 ON CONFLICT：重复登记不新增行，返回原行 id。
	// 索引是部分唯一索引（WHERE dedup_key IS NOT NULL），所以 ON CONFLICT 的推断条件
	// **必须带上同一个谓词**——PG 不会用不带谓词的形式去推断部分索引（本机实测报 42P10）。
	if db == nil {
		db = s.db
	}
	db = db.Table(s.tbl("memory_jobs"))
	if job.DedupKey != nil && *job.DedupKey != "" {
		err := db.WithContext(ctx).Exec(s.q(
			`INSERT INTO memory_jobs (id, run_id, session_id, tenant_id, user_id, workspace,
			    kind, target_layer, quote, source_seq, trace_parent, status, attempts,
			    next_attempt_at, claim_epoch, dedup_key, last_error, created_at, updated_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 0, ?, '', ?, ?)
			 ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING`),
			job.ID, job.RunID, job.SessionID, job.TenantID, job.UserID, job.Workspace,
			job.Kind, job.TargetLayer, job.Quote, job.SourceSeq, job.TraceParent, job.Status,
			job.NextAttemptAt, *job.DedupKey, job.CreatedAt, job.UpdatedAt).Error
		if err != nil {
			return "", err
		}
		var existing string
		err = db.WithContext(ctx).Raw(s.q(
			`SELECT id FROM memory_jobs WHERE dedup_key = ?`), *job.DedupKey).Scan(&existing).Error
		if err != nil {
			return "", err
		}
		if existing != "" {
			return existing, nil
		}
		return job.ID, nil
	}

	err := db.WithContext(ctx).Create(&job).Error
	if err != nil {
		return "", err
	}
	return job.ID, nil
}

// ClaimMemoryJob 领取一条待处理任务：pending → running。
//
// claim 时 claim_epoch+1、attempts+1，并写 lease_until（崩溃后别的副本按它捡回）。
// 返回带 claim_epoch 的任务快照——**后续写回必须带同一个 claim_epoch**：
// 旧 epoch 的写一律写不进去（见 CompleteMemoryJob / FailMemoryJob）。
func (s *Service) ClaimMemoryJob(ctx context.Context, kind string) (*MemoryJob, error) {
	var job MemoryJob
	err := s.db.WithContext(ctx).Raw(
		`UPDATE memory_jobs SET status = 'running', attempts = attempts + 1,
		        claim_epoch = claim_epoch + 1,
		        lease_until = now() + make_interval(secs => ?), updated_at = now()
		  WHERE id = (
		    SELECT id FROM memory_jobs
		     WHERE status = 'pending' AND next_attempt_at <= now()
		       AND (? = '' OR kind = ?)
		     ORDER BY next_attempt_at, created_at
		     LIMIT 1 FOR UPDATE SKIP LOCKED)
		 RETURNING id, run_id, session_id, tenant_id, user_id, workspace, kind, target_layer,
		           target_id, quote, source_seq, trace_parent, status, attempts, claim_epoch, lease_until,
		           next_attempt_at, dedup_key, created_at, updated_at`,
		memoryJobLease.Seconds(), kind, kind).Scan(&job).Error
	if err != nil {
		return nil, err
	}
	if job.ID == "" {
		return nil, nil
	}
	return &job, nil
}

// CompleteMemoryJob 把一条 running 任务翻成 done。
//
// **旧 claim_epoch 不能翻 done**：WHERE 里带 claim_epoch = ?，
// 对不上就一行都不改（被别的副本重新 claim 过的旧 attempt 迟到不改状态）。
func (s *Service) CompleteMemoryJob(ctx context.Context, id string, claimEpoch int64) error {
	return s.db.WithContext(ctx).Exec(
		`UPDATE memory_jobs SET status = 'done', lease_until = NULL, last_error = '', updated_at = now()
		  WHERE id = ? AND status = 'running' AND claim_epoch = ?`,
		id, claimEpoch).Error
}

// FailMemoryJob 记一次失败：running → pending（回退重试，写 last_error 与 next_attempt_at）
// 或 running → failed（attempts 用尽）。
//
// 退避按**本行的 attempts** 走 1 / 5 / 30 分钟（doc/65 §4.6）：attempts=1（第一次失败）
// → 1 分钟，attempts=2 → 5 分钟，attempts=3 → failed。用 SQL 数组按下标取，
// 不需要调用方传次数（调用方手里的 attempts 可能已过期）。
//
// **旧 claim_epoch 不能覆盖错误**：同 CompleteMemoryJob，WHERE 带 claim_epoch = ?——
// 对不上的旧 attempt 既翻不了状态，也覆盖不了 last_error。
func (s *Service) FailMemoryJob(ctx context.Context, id string, claimEpoch int64, cause error) error {
	msg := ""
	if cause != nil {
		msg = cause.Error()
	}
	if len(memoryRetryBackoff) != 3 {
		panic("memoryRetryBackoff 必须是 1/5/30 分钟三档（FailMemoryJob 的 SQL 按下标取）")
	}
	return s.db.WithContext(ctx).Exec(
		`UPDATE memory_jobs
		    SET status = CASE WHEN attempts >= ? THEN 'failed' ELSE 'pending' END,
		        lease_until = NULL,
		        last_error = ?,
		        next_attempt_at = CASE WHEN attempts >= ? THEN next_attempt_at
		                              ELSE now() + make_interval(secs =>
		                                    (ARRAY[?::double precision, ?::double precision, ?::double precision])[attempts]) END,
		        updated_at = now()
		  WHERE id = ? AND status = 'running' AND claim_epoch = ?`,
		memoryMaxAttempts, msg, memoryMaxAttempts,
		memoryRetryBackoff[0].Seconds(), memoryRetryBackoff[1].Seconds(), memoryRetryBackoff[2].Seconds(),
		id, claimEpoch).Error
}

// memorySearchIndexDDL 是 memory_items 的 BM25 索引（doc/65 §4.4）。
//
// 逐字按主 Agent 2026-11-09 在本机 PG（pg_search 0.26.2）上实跑验证过的语法：
// 用 **paradedb**（不是 bm25）访问方法；键列 id 必须写在第一位；
// text_fields 指定 chinese_lindera 分词器（中文按 Lindera 切）。
// 仓库既有先例：dialogue.go 的 dialogueSearchIndexDDL。
const memorySearchIndexDDL = `CREATE INDEX IF NOT EXISTS memory_items_search_idx
ON memory_items USING paradedb (id, content)
WITH (text_fields = '{"content": {"tokenizer": {"type": "chinese_lindera"}}}')`

// memoryTokenizerJSON 是查询侧（BM25 召回、词集校验）的分词器声明——必须与上面索引 DDL
// 里的一致，否则查询切词与索引切词不同、词面命中失真。
const memoryTokenizerJSON = `{"type": "chinese_lindera"}`

// ensureMemoryViews 建两个读视图（doc/65 §4.1）：
//
//	resident_notes = layer='resident' 的行；recall_items = layer='recall' 的行。
//
// 普通应用读取只打视图，不直接查基表挑 layer；写事务由统一 Store 方法访问基表。
// 幂等：先 DROP 再 CREATE（CREATE OR REPLACE 在列集变化时会失败）。
// EnsureMemoryViews 建 resident_notes / recall_items。schema 空 = 不带前缀（SQLite）。
func EnsureMemoryViews(db *gorm.DB, schemaName string) error {
	q := func(name string) string {
		if schemaName == "" {
			return name
		}
		return schemaName + "." + name
	}
	for _, v := range []string{"resident_notes", "recall_items"} {
		if err := db.Exec(`DROP VIEW IF EXISTS ` + q(v)).Error; err != nil {
			return err
		}
	}
	if err := db.Exec(`CREATE VIEW ` + q("resident_notes") + ` AS SELECT * FROM ` + q("memory_items") + ` WHERE layer = 'resident'`).Error; err != nil {
		return err
	}
	return db.Exec(`CREATE VIEW ` + q("recall_items") + ` AS SELECT * FROM ` + q("memory_items") + ` WHERE layer = 'recall'`).Error
}

// EnsureMemoryIndexes 在启动装配期建 pipeline 记忆的视图与索引（doc/65 §4.1/§4.4）。
//
// 由 cmd/yktako/main.go 在启动装配期调用（与 EnsureDialogueIndex 同一层）。建的是：
//   - 两个视图：resident_notes（layer='resident'）、recall_items（layer='recall'）；
//   - 普通索引：常驻快照读取、状态筛选（可见域与 superseded_by 由 GORM tag 建）。
//   - BM25 索引：memory_items_search_idx（pg_search 的 paradedb 访问方法）。
//
// BM25 索引需要 pg_search 扩展已安装；缺失时返回错误由调用方决定退出
// （与 EnsureDialogueIndex 的 fail fast 一致，但这里不自己 log.Fatal）。
func (s *Service) EnsureMemoryIndexes(ctx context.Context) error {
	lock := s.deps.DDLLock
	if lock == nil {
		lock = func(db *gorm.DB, fn func(*gorm.DB) error) error { return fn(db) }
	}
	return lock(s.db.WithContext(ctx), func(db *gorm.DB) error {
		if err := EnsureMemoryViews(db, s.cfg.Schema); err != nil {
			return err
		}
		items := s.tbl("memory_items")
		for _, ddl := range []string{
			`CREATE INDEX IF NOT EXISTS memory_items_resident_read ON ` + items + ` (tenant_id, user_id, created_at DESC) WHERE layer = 'resident'`,
			`CREATE INDEX IF NOT EXISTS memory_items_state_idx ON ` + items + ` (state)`,
		} {
			if err := db.Exec(ddl).Error; err != nil {
				return err
			}
		}

		// BM25 索引：pg_search 未预加载 / 扩展缺失 → 明确报错（调用方 fail fast）。
		// 错误文案不建议 TAKO_RAG=off——那只控制 dialogue_chunks，与记忆索引无关（施工包 §5.1）。
		var preload string
		if err := db.Raw(`SELECT current_setting('shared_preload_libraries')`).Scan(&preload).Error; err != nil {
			return err
		}
		loaded := false
		for _, p := range strings.Split(preload, ",") {
			if strings.TrimSpace(p) == "pg_search" {
				loaded = true
				break
			}
		}
		if !loaded {
			return fmt.Errorf("pg_search 未预加载（shared_preload_libraries=%q）：给 PG 加 shared_preload_libraries='pg_search' 并重启", preload)
		}
		var ext int
		if err := db.Raw(`SELECT COUNT(*) FROM pg_extension WHERE extname = 'pg_search'`).Scan(&ext).Error; err != nil {
			return err
		}
		if ext == 0 {
			return fmt.Errorf("pg_search 扩展未安装：psql -p <port> -d <db> -c 'CREATE EXTENSION pg_search CASCADE'（依赖 vector）")
		}
		return db.Exec(`CREATE INDEX IF NOT EXISTS memory_items_search_idx
ON ` + s.tbl("memory_items") + ` USING paradedb (id, content)
WITH (text_fields = '{"content": {"tokenizer": {"type": "chinese_lindera"}}}')`).Error
	})
}
