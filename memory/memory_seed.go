package memory

import (
	"context"
	"time"
)

// DevMemorySeed 的内核副本。字段与 runengine.DevMemorySeed 一致，handler 逐字段传入。
type MemorySeed struct {
	Layer       string
	Scope       string
	State       string
	Content     string
	Quote       string
	WorkspaceID string
}

// SeedMemoryFact 插一条手动种下的记忆（dev 工具用）。
func (s *Service) SeedMemoryFact(ctx context.Context, seed MemorySeed) (string, error) {
	v := s.viewer(ctx)
	id, err := memoryRowID("mem_")
	if err != nil {
		return "", err
	}
	userID := v.ScopeUser
	if seed.Scope == MemoryScopeWorkspace {
		userID = ""
	}
	var leftActive, removedAt *time.Time
	now := time.Now()
	if seed.State != MemoryStateActive {
		leftActive = &now
	}
	if seed.State == MemoryStateRemoved {
		removedAt = &now
	}
	err = s.db.WithContext(ctx).Exec(`
INSERT INTO memory_items (id, tenant_id, user_id, workspace, layer, scope, content, quote,
        source, source_session_id, source_run_id, source_seq, state, left_active_at, removed_at, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'model', '', '', 0, ?, ?, ?, now(), now())`,
		id, v.ScopeTenant, userID, seed.WorkspaceID, seed.Layer, seed.Scope, seed.Content, seed.Quote,
		seed.State, leftActive, removedAt).Error
	return id, err
}
