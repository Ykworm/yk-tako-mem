// 本文件：按租户／用户／格汇总的查询（第二包的控制台读这一组）。
//
// 三条路对应控制台「模型调用」页的三个视角：
//
//	SummaryByTenant —— 这个租户一共调了多少（按用途与生效级别分组）；
//	SummaryByUser   —— 这个租户里谁调了多少；
//	SummaryByLevel  —— 这个租户里哪一格（哪一级配置）用得最多。
//
// 三个函数都**按租户隔离**：控制台是按组织看的，跨租户的行不许出现在别人的汇总里。
package calllog

import (
	"context"
	"time"
)

// Summary 是一行汇总。
//
// 分组键（TenantID / UserID / Level / Purpose）里用得上的那几列有值，其余是空串。
type Summary struct {
	// TenantID 是租户。
	TenantID string
	// UserID 是用户（按用户分组时才有值）。
	UserID string
	// Level 是生效级别（按级别分组时才有值）。
	Level string
	// Purpose 是用途（按用途分组时才有值）。
	Purpose string
	// Calls 是这一组调了几次。
	Calls int64
	// Failures 是其中失败了几次。
	Failures int64
	// PromptTokens 是输入 token 合计。
	PromptTokens int64
	// CompletionTokens 是输出 token 合计。
	CompletionTokens int64
	// TotalTokens 是 token 合计。
	TotalTokens int64
	// DurationMS 是耗时合计（毫秒）。
	DurationMS int64
}

// summaryCols 是三个汇总共用的 SELECT 列表。
const summaryCols = `count(*) AS calls,
	coalesce(sum(CASE WHEN ok THEN 0 ELSE 1 END), 0) AS failures,
	coalesce(sum(prompt_tokens), 0) AS prompt_tokens,
	coalesce(sum(completion_tokens), 0) AS completion_tokens,
	coalesce(sum(total_tokens), 0) AS total_tokens,
	coalesce(sum(duration_ms), 0) AS duration_ms`

// SummaryByTenant 汇总一个租户：按用途与生效级别分组。
//
// since 是零值 = 不看时间（从最早的行算起）。
func (s *Store) SummaryByTenant(ctx context.Context, tenantID string, since time.Time) ([]Summary, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	var out []Summary
	err := s.db.WithContext(ctx).
		Model(&Record{}).
		Select("purpose, level, "+summaryCols).
		Where("tenant_id = ?", tenantID).
		Where(sinceClause(since), sinceArgs(since)...).
		Group("purpose, level").
		Order("purpose, level").
		Scan(&out).Error
	return out, err
}

// SummaryByUser 汇总一个租户里的用户：按用户分组。
func (s *Store) SummaryByUser(ctx context.Context, tenantID string, since time.Time) ([]Summary, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	var out []Summary
	err := s.db.WithContext(ctx).
		Model(&Record{}).
		Select("user_id, "+summaryCols).
		Where("tenant_id = ?", tenantID).
		Where(sinceClause(since), sinceArgs(since)...).
		Group("user_id").
		Order("user_id").
		Scan(&out).Error
	return out, err
}

// SummaryByLevel 汇总一个租户：按生效级别（哪一格）分组。
func (s *Store) SummaryByLevel(ctx context.Context, tenantID string, since time.Time) ([]Summary, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	var out []Summary
	err := s.db.WithContext(ctx).
		Model(&Record{}).
		Select("level, "+summaryCols).
		Where("tenant_id = ?", tenantID).
		Where(sinceClause(since), sinceArgs(since)...).
		Group("level").
		Order("level").
		Scan(&out).Error
	return out, err
}

// sinceClause 把「从什么时候起」变成一个 where 片段。零值 = 不限。
func sinceClause(since time.Time) string {
	if since.IsZero() {
		return "1 = 1"
	}
	return "created_at >= ?"
}

// sinceArgs 配 sinceClause 的参数（顺序与片段里的 ? 一一对应）。
func sinceArgs(since time.Time) []any {
	if since.IsZero() {
		return nil
	}
	return []any{since.UTC()}
}
