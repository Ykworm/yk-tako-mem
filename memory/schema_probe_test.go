package memory

import (
	"context"
	"testing"
	"time"

	"github.com/Ykworm/yk-tako-mem/memory/internal/testdb"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// TestSchemaProbeTM 把表建在 tm_probe，而不是 public。
// 连接的 search_path 只有 tm_probe：漏加前缀的 SQL 找不到表，不会悄悄写进 public。
func TestSchemaProbeTM(t *testing.T) {
	name, err := testdb.NewName()
	if err != nil {
		t.Fatal(err)
	}
	admin, err := gorm.Open(postgres.Open(testPGAdminDSN), &gorm.Config{})
	if err != nil {
		t.Fatalf("连 5433 失败: %v", err)
	}
	if err := admin.Exec("CREATE DATABASE " + name).Error; err != nil {
		t.Fatal(err)
	}
	testdb.RegisterDrop(t, admin, name)

	plain, err := gorm.Open(postgres.Open(testPGDSN(name)), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.Exec(`CREATE EXTENSION IF NOT EXISTS pg_search CASCADE`).Error; err != nil {
		t.Fatal(err)
	}
	if sqlDB, err := plain.DB(); err == nil {
		_ = sqlDB.Close()
	}

	dsn := testPGDSN(name) + " options=-csearch_path=tm_probe"
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})

	if err := MigrateModels(db, "tm_probe"); err != nil {
		t.Fatal(err)
	}
	if err := EnsureMemoryViews(db, "tm_probe"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE TABLE runlog_entries (
		id text PRIMARY KEY, session_id text, seq bigint, run_id text,
		role text, text text, agent text, created_at timestamptz
	)`).Error; err != nil {
		t.Fatal(err)
	}

	svc, err := New(db, MemoryConfig{
		TenantID: "t_probe", Workspace: "/tmp/probe", Schema: "tm_probe",
		Extract: true, Recall: true,
	}, testDeps())
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.EnsureMemoryIndexes(context.Background()); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	item := MemoryItem{
		Layer: MemoryLayerRecall, Scope: MemoryScopeUser, State: MemoryStateActive,
		Content: "deck 放在 output/deck.html", TenantID: "t_probe", UserID: "u_probe",
		CreatedAt: now, UpdatedAt: now,
	}
	if err := svc.DB().Create(&item).Error; err != nil {
		t.Fatal(err)
	}

	items, err := svc.RecallMemoryItems(context.Background(), "deck")
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Content != item.Content {
		t.Fatalf("BM25 = %+v, want 这一条", items)
	}

	dedup := "postrun:r_probe"
	jobID, err := svc.RegisterMemoryJob(context.Background(), MemoryJobSpec{
		RunID: "r_probe", SessionID: "s_probe", TenantID: "t_probe", UserID: "u_probe",
		Workspace: "p_probe", Kind: MemoryJobKindPostrun, DedupKey: &dedup,
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := svc.ClaimMemoryJob(context.Background(), MemoryJobKindPostrun)
	if err != nil || claimed == nil || claimed.ID != jobID {
		t.Fatalf("claim = %+v err=%v, want %s", claimed, err, jobID)
	}

	var inProbe, inPublic int64
	if err := db.Raw(`SELECT COUNT(*) FROM tm_probe.memory_items`).Scan(&inProbe).Error; err != nil {
		t.Fatal(err)
	}
	if inProbe != 1 {
		t.Fatalf("tm_probe.memory_items = %d, want 1", inProbe)
	}
	if err := db.Raw(`SELECT COUNT(*) FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relname IN ('memory_items', 'memory_jobs')`).Scan(&inPublic).Error; err != nil {
		t.Fatal(err)
	}
	if inPublic != 0 {
		t.Fatalf("public 里有 %d 张记忆表, want 0", inPublic)
	}
	var jobs int64
	if err := db.Raw(`SELECT COUNT(*) FROM tm_probe.memory_jobs WHERE status = 'running'`).Scan(&jobs).Error; err != nil {
		t.Fatal(err)
	}
	if jobs != 1 {
		t.Fatalf("tm_probe.memory_jobs running = %d, want 1", jobs)
	}
}
