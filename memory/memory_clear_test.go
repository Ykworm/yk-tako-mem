package memory

import (
	"context"
	"testing"
	"time"
)

func TestClearMemoryForPrincipalScoped(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore(t)
	now := time.Now().UTC()
	rows := []MemoryItem{
		{ID: "m_user", TenantID: "t1", UserID: "u1", Workspace: "", Scope: MemoryScopeUser, Layer: MemoryLayerRecall, State: MemoryStateActive, Content: "user fact", CreatedAt: now, UpdatedAt: now},
		{ID: "m_ws", TenantID: "t1", UserID: "u1", Workspace: "p1", Scope: MemoryScopeWorkspace, Layer: MemoryLayerRecall, State: MemoryStateActive, Content: "ws fact", CreatedAt: now, UpdatedAt: now},
		{ID: "m_other_ws", TenantID: "t1", UserID: "u1", Workspace: "p2", Scope: MemoryScopeWorkspace, Layer: MemoryLayerRecall, State: MemoryStateActive, Content: "other project", CreatedAt: now, UpdatedAt: now},
		{ID: "m_other_user", TenantID: "t1", UserID: "u2", Workspace: "p1", Scope: MemoryScopeWorkspace, Layer: MemoryLayerRecall, State: MemoryStateActive, Content: "not mine", CreatedAt: now, UpdatedAt: now},
	}
	for i := range rows {
		if err := s.DB().Create(&rows[i]).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DB().Create(&MemoryJob{
		ID: "j1", Kind: MemoryJobKindPostrun, TenantID: "t1", UserID: "u1", Workspace: "p1",
		Status: MemoryJobStatusPending, NextAttemptAt: now, CreatedAt: now, UpdatedAt: now,
	}).Error; err != nil {
		t.Fatal(err)
	}

	items, jobs, err := s.ClearMemoryForPrincipal(ctx, "t1", "u1", "p1")
	if err != nil {
		t.Fatal(err)
	}
	if items != 2 {
		t.Fatalf("itemsDeleted = %d, want 2 (user + p1 workspace)", items)
	}
	if jobs != 1 {
		t.Fatalf("jobsDeleted = %d, want 1", jobs)
	}

	var left []MemoryItem
	if err := s.DB().Order("id").Find(&left).Error; err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, it := range left {
		got[it.ID] = true
	}
	if !got["m_other_ws"] || !got["m_other_user"] {
		t.Fatalf("should keep other project / other user, got %+v", got)
	}
	if got["m_user"] || got["m_ws"] {
		t.Fatalf("should have cleared user + p1, got %+v", got)
	}
}

func TestClearMemoryForPrincipalAllForUser(t *testing.T) {
	ctx := context.Background()
	s := newMemoryStore(t)
	now := time.Now().UTC()
	for _, it := range []MemoryItem{
		{ID: "a", TenantID: "t1", UserID: "u1", Workspace: "p1", Scope: MemoryScopeWorkspace, Layer: MemoryLayerRecall, State: MemoryStateActive, Content: "a", CreatedAt: now, UpdatedAt: now},
		{ID: "b", TenantID: "t1", UserID: "u1", Workspace: "", Scope: MemoryScopeUser, Layer: MemoryLayerRecall, State: MemoryStateActive, Content: "b", CreatedAt: now, UpdatedAt: now},
		{ID: "c", TenantID: "t1", UserID: "u2", Workspace: "", Scope: MemoryScopeUser, Layer: MemoryLayerRecall, State: MemoryStateActive, Content: "c", CreatedAt: now, UpdatedAt: now},
	} {
		row := it
		if err := s.DB().Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	items, _, err := s.ClearMemoryForPrincipal(ctx, "t1", "u1", "")
	if err != nil {
		t.Fatal(err)
	}
	if items != 2 {
		t.Fatalf("itemsDeleted = %d, want 2", items)
	}
	var n int64
	if err := s.DB().Model(&MemoryItem{}).Where("id = ?", "c").Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatal("other user must remain")
	}
}
