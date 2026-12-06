package memory

import (
	"context"
	"log"
	"strings"

	"github.com/cloudwego/eino/components/tool"
	"gorm.io/gorm"
)

// Tools 按模式和开关装配 master 的记忆工具。wake 是登记提交后的叫醒，可空。
func (s *Service) Tools(wake ...MemoryWakeFunc) ([]tool.BaseTool, error) {
	if s == nil {
		return nil, nil
	}
	if s.markdownMode() {
		t, err := newMemoryMarkdownTool(s)
		if err != nil {
			return nil, err
		}
		return []tool.BaseTool{t}, nil
	}
	var out []tool.BaseTool
	if s.cfg.Extract {
		if len(wake) == 0 && s.wake != nil {
			wake = []MemoryWakeFunc{s.wake}
		}
		t, err := newMemoryDispatchTool(s, wake...)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if s.cfg.Recall {
		t, err := newSearchMemoryTool(s)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, nil
}

// Snapshot 渲染这场 run 起手要钉进系统提示的记忆段。
func (s *Service) Snapshot(ctx context.Context) (string, error) {
	if s == nil {
		return "", nil
	}
	if s.markdownMode() {
		return renderMarkdownMemorySnapshot(ctx, s)
	}
	return s.renderResidentSnapshot(ctx)
}

func (s *Service) renderResidentSnapshot(ctx context.Context) (string, error) {
	items, err := s.ListVisibleMemoryItems(ctx, MemoryLayerResident, 0)
	if err != nil {
		return "", err
	}
	if len(items) == 0 {
		return "常驻记忆：（空）", nil
	}
	var b strings.Builder
	b.WriteString("常驻记忆（每场 run 都要遵守的规矩；本场中途的写入要到下一场才进入这里）：")
	for _, it := range items {
		b.WriteString("\n")
		if it.Scope == MemoryScopeWorkspace {
			b.WriteString("[项目] ")
		} else {
			b.WriteString("[个人] ")
		}
		if scanMemoryInvisible(it.Content) != "" {
			b.WriteString("[BLOCKED: 此条记忆含人眼不可见字符（" + it.ID + "），不进入系统提示；请用 memory 的 remove 删掉它。]")
			continue
		}
		b.WriteString(it.Content)
	}
	return b.String(), nil
}

// DeleteWorkspaceMemories 删这个项目 scope=workspace 的记忆行和它的任务。user 域留下。
//
// 向量：登记表里每个空间表删一遍这个项目的向量（外键已级联，显式删一遍不留悬念）。
func (s *Service) DeleteWorkspaceMemories(ctx context.Context, tx *gorm.DB, workspaceID string) error {
	if tx == nil {
		tx = s.db
	}
	// 先把 id 捞出来——行删掉之后就没有 id 可删了。
	var ids []string
	if err := tx.WithContext(ctx).Raw(
		`SELECT id FROM `+s.tbl("memory_items")+` WHERE scope = 'workspace' AND workspace = ?`, workspaceID).Scan(&ids).Error; err != nil {
		return err
	}
	if err := tx.WithContext(ctx).Exec(
		`DELETE FROM `+s.tbl("memory_items")+` WHERE scope = 'workspace' AND workspace = ?`, workspaceID).Error; err != nil {
		return err
	}
	if len(ids) > 0 && s.deps.Index != nil {
		spaces, err := s.listSpaces(ctx)
		if err != nil {
			return err
		}
		for _, sp := range spaces {
			if err := s.deps.Index.Delete(ctx, sp.SpaceID, ids); err != nil {
				log.Printf("memory vector: 删项目向量失败（空间 %s 项目 %s）：%v", sp.SpaceID, workspaceID, err)
			}
		}
	}
	return tx.WithContext(ctx).Exec(
		`DELETE FROM `+s.tbl("memory_jobs")+` WHERE workspace = ?`, workspaceID).Error
}

// TruncateAll 清记忆域的表（两张记忆表 + **每个空间表** + 空间登记表）。和调用方的事务一起提交。
func (s *Service) TruncateAll(ctx context.Context, tx *gorm.DB) error {
	if tx == nil {
		tx = s.db
	}
	items, jobs := s.tbl("memory_items"), s.tbl("memory_jobs")
	// 向量臂：先把每个空间表清空（外键已级联，显式清一遍不留悬念）。
	spaces, err := s.listSpaces(ctx)
	if err != nil {
		return err
	}
	for _, sp := range spaces {
		table, err := spaceTableName(sp.SpaceID)
		if err != nil {
			continue
		}
		if !spaceTableExists(tx.WithContext(ctx), s.cfg.Schema, table) {
			continue
		}
		if err := tx.WithContext(ctx).Exec(`DELETE FROM ` + s.tbl(table)).Error; err != nil {
			return err
		}
	}
	if tx.Dialector.Name() != "postgres" {
		if err := tx.WithContext(ctx).Exec(`DELETE FROM ` + items).Error; err != nil {
			return err
		}
		if err := tx.WithContext(ctx).Exec(`DELETE FROM ` + jobs).Error; err != nil {
			return err
		}
		if !spaceTableExists(tx.WithContext(ctx), s.cfg.Schema, spaceRegistryTable) {
			return nil
		}
		return tx.WithContext(ctx).Exec(`DELETE FROM ` + s.tbl(spaceRegistryTable)).Error
	}
	if err := tx.WithContext(ctx).Exec(`TRUNCATE TABLE ` + items + `, ` + jobs + ` CASCADE`).Error; err != nil {
		return err
	}
	// 登记表也清掉——空间没了，下次用到时按同一个空间号重新建。
	if !spaceTableExists(tx.WithContext(ctx), s.cfg.Schema, spaceRegistryTable) {
		return nil
	}
	return tx.WithContext(ctx).Exec(`DELETE FROM ` + s.tbl(spaceRegistryTable)).Error
}

// SetWake 记下消费者的叫醒函数。Tools 没另传 wake 时用它。
func (s *Service) SetWake(w MemoryWakeFunc) {
	if s != nil {
		s.wake = w
	}
}

// PostrunJob 是 run 定稿时要登记的兜底任务。TenantID 空则用 DefaultTenant。
type PostrunJob struct {
	RunID         RunID
	SessionID     SessionID
	TenantID      string
	DefaultTenant string
	UserID        string
	Workspace     string
}

// RegisterPostrun 在调用方的事务里登记 postrun。租户空串收成 DefaultTenant，再空收成配置里的租户。
func (s *Service) RegisterPostrun(ctx context.Context, tx *gorm.DB, job PostrunJob) error {
	if s == nil {
		return nil
	}
	tid := job.TenantID
	if tid == "" {
		tid = job.DefaultTenant
	}
	if tid == "" {
		tid = s.cfg.TenantID
	}
	dedup := "postrun:" + string(job.RunID)
	_, err := s.RegisterMemoryJobTx(ctx, tx, MemoryJobSpec{
		RunID:       job.RunID,
		SessionID:   job.SessionID,
		TenantID:    tid,
		UserID:      job.UserID,
		Workspace:   job.Workspace,
		Kind:        MemoryJobKindPostrun,
		TargetLayer: MemoryLayerRecall,
		DedupKey:    &dedup,
	})
	return err
}

// ParseMarkdownEntries / MarkdownEntryRunes 给模式迁移工具用，规则与文件工具同一份。
func ParseMarkdownEntries(raw []byte) ([]string, error) { return parseMemoryEntries(raw) }

func MarkdownEntryRunes(entries []string) int { return memoryEntriesRunes(entries) }

// MarkdownFileSpec 是两份记忆文件的名字和容量。
func MarkdownFileSpec() (userFile, workspaceFile, sep string, userCap, workspaceCap int) {
	return memoryUserFileName, memoryWorkspaceFileName, memoryEntrySep, memoryUserCap, memoryWorkspaceCap
}
