package memory

import (
	"context"
	"testing"
	"time"
)

func TestBatchInsertMemoryItemsWritesWithoutJobs(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore(t)
	created := "2023-05-24T12:00:00Z"
	res, err := s.BatchInsertMemoryItems(ctx, "t1", "u1", "p1", []BatchMemoryItem{
		{Content: "用户喜欢喝手冲咖啡", Scope: MemoryScopeUser, Layer: MemoryLayerRecall, CreatedAt: &created},
		{Content: "本项目用 Go", Scope: MemoryScopeWorkspace, Layer: MemoryLayerRecall},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Written != 2 || res.Rejected != 0 {
		t.Fatalf("res = %+v, want written=2 rejected=0", res)
	}
	var n int64
	if err := s.DB().Raw(`SELECT count(*) FROM memory_jobs`).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("batch 不应写 memory_jobs，got %d", n)
	}
	var userItem MemoryItem
	if err := s.DB().Where("content = ?", "用户喜欢喝手冲咖啡").First(&userItem).Error; err != nil {
		t.Fatal(err)
	}
	if userItem.Workspace != "" {
		t.Fatalf("user scope workspace = %q, want empty", userItem.Workspace)
	}
	wantCreated, _ := time.Parse(time.RFC3339, created)
	if !userItem.CreatedAt.Equal(wantCreated) {
		t.Fatalf("createdAt = %v, want %v", userItem.CreatedAt, wantCreated)
	}
	var wsItem MemoryItem
	if err := s.DB().Where("content = ?", "本项目用 Go").First(&wsItem).Error; err != nil {
		t.Fatal(err)
	}
	if wsItem.Workspace != "p1" {
		t.Fatalf("workspace = %q, want p1", wsItem.Workspace)
	}
}

func TestBatchInsertMemoryItemsRejectsEmpty(t *testing.T) {
	s := newMemoryStore(t)
	_, err := s.BatchInsertMemoryItems(context.Background(), "t1", "u1", "", nil)
	if err == nil {
		t.Fatal("empty items should fail")
	}
}

func TestBatchInsertMemoryItemsRequiresWorkspaceForScope(t *testing.T) {
	s := newMemoryStore(t)
	_, err := s.BatchInsertMemoryItems(context.Background(), "t1", "u1", "", []BatchMemoryItem{
		{Content: "项目事实", Scope: MemoryScopeWorkspace},
	})
	if err == nil {
		t.Fatal("workspace scope without workspaceId should fail")
	}
}
