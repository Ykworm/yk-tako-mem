package memory

// Remember：把一段对话 messages 同步抽进 memory_items（对齐 Mem0 add 测法）。
//
// 不登记 memory_jobs、不写 runlog、不跑 Agent。复用抽取三段（抽条目 → 筛相关 → 裁决）
// 与写库治理；用进程内 synthetic job 只携带 tenant/user/workspace，不落 jobs 表。

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
	"gorm.io/gorm"
)

// MemoryJobKindRemember 仅用于进程内 synthetic job（不入库、不对账）。
const MemoryJobKindRemember = "remember"

// RememberMessage 是 Remember 请求里的一轮对话。
type RememberMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// RememberRequest 是 POST /api/memory/remember 的请求体。
type RememberRequest struct {
	WorkspaceID string            `json:"workspaceId"`
	Messages    []RememberMessage `json:"messages"`
	// ObservedAt 是观测时间（RFC3339）。可空：空则用当前 UTC；C4 在无 runlog 时本拍只作记录，不替代 run 证据链。
	ObservedAt string `json:"observedAt"`
}

// RememberResult 是同步抽取的结果摘要。
type RememberResult struct {
	Entries      int `json:"entries"`
	ItemsWritten int `json:"itemsWritten"`
	Actions      int `json:"actions"`
}

// renderRememberInput 把 messages 收成抽取器吃的对话文本（带观测时间锚点）。
func renderRememberInput(messages []RememberMessage, observedAt time.Time) string {
	var b strings.Builder
	b.WriteString("【观测时间（UTC）】")
	b.WriteString(observedAt.UTC().Format(time.RFC3339))
	b.WriteString("\n")
	b.WriteString(memoryNowLine())
	for _, m := range messages {
		role := strings.TrimSpace(m.Role)
		content := strings.TrimSpace(m.Content)
		if content == "" {
			continue
		}
		switch role {
		case "assistant":
			b.WriteString("助手：")
		case "system":
			b.WriteString("系统：")
		default:
			b.WriteString("用户：")
		}
		b.WriteString(clipMemoryText(content, memoryContentCap))
		b.WriteString("\n")
	}
	return clipMemoryText(b.String(), memoryExtractInputCap)
}

// Remember 同步跑抽取三段并写库。getModel / counter 可空：租户模型没装时退回 getModel。
func (s *Service) Remember(ctx context.Context, tenantID, userID, workspace string, messages []RememberMessage, observedAt time.Time, getModel MemoryModelFunc, counter TokenCounter) (RememberResult, error) {
	return newMemoryExtractor(s, getModel, counter).processRemember(ctx, tenantID, userID, workspace, messages, observedAt)
}

// processRemember 同步跑抽取三段并写库（无 MemoryJob 行、无 runlog）。
func (e *memoryExtractor) processRemember(ctx context.Context, tenantID, userID, workspace string, messages []RememberMessage, observedAt time.Time) (RememberResult, error) {
	var out RememberResult
	if e == nil || e.store == nil {
		return out, errors.New("抽取器未装配")
	}
	if tenantID == "" || userID == "" {
		return out, errors.New("缺租户或用户")
	}
	if len(messages) == 0 {
		return out, errors.New("messages 不能为空")
	}
	hasContent := false
	for _, m := range messages {
		if strings.TrimSpace(m.Content) != "" {
			hasContent = true
			break
		}
	}
	if !hasContent {
		return out, errors.New("messages 没有有效正文")
	}
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}

	job := &MemoryJob{
		ID:         "remember_" + strings.ToLower(ulid.Make().String()),
		Kind:       MemoryJobKindRemember,
		TenantID:   tenantID,
		UserID:     userID,
		Workspace:  workspace,
		Status:     MemoryJobStatusRunning,
		ClaimEpoch: 1,
	}

	m, err := e.memoryModel(ctx, job)
	if err != nil {
		return out, err
	}
	input := renderRememberInput(messages, observedAt)
	entries, err := e.extractEntries(ctx, m, job, input)
	if err != nil {
		return out, err
	}
	out.Entries = len(entries)
	if len(entries) == 0 {
		return out, nil
	}

	candidates, err := e.loadCandidates(ctx, job)
	if err != nil {
		return out, err
	}
	relevant, _, _, _, err := e.screenCandidates(ctx, m, job, entries, candidates)
	if err != nil {
		return out, err
	}
	byIndex := make(map[int]memoryExtractCandidate, len(candidates))
	for _, c := range candidates {
		byIndex[c.Index] = c
	}
	relevantCands := make([]memoryExtractCandidate, 0, len(relevant))
	for _, i := range relevant {
		if c, ok := byIndex[i]; ok {
			relevantCands = append(relevantCands, c)
		}
	}
	actions, err := e.finalActions(ctx, m, job, entries, relevantCands)
	if err != nil {
		return out, err
	}
	out.Actions = len(actions)
	written, err := e.applyRememberActions(ctx, job, candidates, actions)
	if err != nil {
		return out, err
	}
	out.ItemsWritten = written
	return out, nil
}

// applyRememberActions 与 applyActions 同款写库治理，但不碰 memory_jobs（无认领、无批次行）。
func (e *memoryExtractor) applyRememberActions(ctx context.Context, job *MemoryJob, candidates []memoryExtractCandidate, actions []memoryAction) (int, error) {
	byIndex := make(map[int]memoryExtractCandidate, len(candidates))
	for _, c := range candidates {
		byIndex[c.Index] = c
	}
	if actions == nil {
		actions = []memoryAction{}
	}
	written := 0
	err := e.store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if len(actions) > memoryMaxActions {
			return fmt.Errorf("最终动作 %d 条，超过上限 %d 条", len(actions), memoryMaxActions)
		}
		ws := job.Workspace
		if ws == "" {
			ws = "remember:" + job.UserID
		}
		if err := tx.Exec(`SELECT pg_advisory_xact_lock(hashtextextended('memory:' || ?, 0))`, ws).Error; err != nil {
			return err
		}
		now := time.Now()
		for _, a := range actions {
			switch a.Op {
			case memoryOpCoveredByResident:
				continue
			case memoryOpInsert:
				id, err := e.insertAction(ctx, tx, job, a, now)
				if err != nil {
					return err
				}
				if id != "" {
					written++
				}
			case memoryOpReplace:
				n, err := e.replaceAction(ctx, tx, job, a, byIndex, now)
				if err != nil {
					return err
				}
				written += n
			case memoryOpMerge:
				n, err := e.mergeAction(ctx, tx, job, a, byIndex, now)
				if err != nil {
					return err
				}
				written += n
			case memoryOpConflict:
				if err := e.conflictAction(tx, a, byIndex, now); err != nil {
					return err
				}
			case memoryOpSupersedeByResident:
				if err := e.supersedeByResidentAction(tx, a, byIndex, now); err != nil {
					return err
				}
			case memoryOpRemove:
				n, err := e.removeAction(tx, job, a, byIndex, now)
				if err != nil {
					return err
				}
				written += n
			}
		}
		return e.checkResidentBudget(ctx, tx, job)
	})
	if err != nil {
		return 0, err
	}
	return written, nil
}
