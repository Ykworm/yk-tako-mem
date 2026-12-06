package memory

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestProcessRememberInsertsWithoutJob(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore(t)
	e, m := newScriptExtractor(t, s,
		`{"entries":[{"scope":"user","content":"用户在 Nordstrom 周年庆花了 500 美元买护肤","quote":"invested $500"}]}`,
		`{"actions":[{"op":"insert","scope":"user","content":"用户在 Nordstrom 周年庆花了 500 美元买护肤","quote":"invested $500"}]}`,
	)
	res, err := e.processRemember(ctx, "t1", "u1", "p1", []RememberMessage{
		{Role: "user", Content: "I've recently invested $500 in high-end skincare during the Nordstrom anniversary sale."},
		{Role: "assistant", Content: "Got it — I'll remember that."},
	}, time.Date(2023, 5, 24, 12, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if res.Entries != 1 || res.ItemsWritten != 1 || res.Actions != 1 {
		t.Fatalf("res = %+v, want entries=1 itemsWritten=1 actions=1", res)
	}
	if m.callCount() != 2 {
		t.Fatalf("模型调用 %d 次, want 2（无候选时跳过筛相关）", m.callCount())
	}
	var n int64
	if err := s.DB().Raw(`SELECT count(*) FROM memory_jobs`).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("Remember 不应写 memory_jobs，got %d", n)
	}
	var item MemoryItem
	if err := s.DB().Where("content LIKE ?", "%Nordstrom%").First(&item).Error; err != nil {
		t.Fatalf("记忆未写入: %v", err)
	}
	if item.Source != MemorySourceExtracted {
		t.Fatalf("source = %q, want extracted", item.Source)
	}
	if item.SourceRunID != "" || item.SourceSessionID != "" {
		t.Fatalf("不应绑 run/session：run=%q session=%q", item.SourceRunID, item.SourceSessionID)
	}
}

func TestProcessRememberRejectsEmptyMessages(t *testing.T) {
	e := newMemoryExtractor(newMemoryStore(t), nil, nil)
	_, err := e.processRemember(context.Background(), "t1", "u1", "", nil, time.Time{})
	if err == nil {
		t.Fatal("empty messages should fail")
	}
}

func TestRenderRememberInputIncludesRoles(t *testing.T) {
	got := renderRememberInput([]RememberMessage{
		{Role: "user", Content: "hello"},
		{Role: "assistant", Content: "hi"},
	}, time.Date(2023, 1, 2, 3, 4, 5, 0, time.UTC))
	for _, part := range []string{"用户：hello", "助手：hi", "2023-01-02T03:04:05Z"} {
		if !strings.Contains(got, part) {
			t.Fatalf("input missing %q:\n%s", part, got)
		}
	}
}
