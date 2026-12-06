package memory

// 本文件：向量臂（doc/109 §9；施工包 M6）的单元测试。
//
// 覆盖：建空间（幂等／并发只建一次／维度不一致报错不覆盖）、两个维度不同的空间并存、
// 向量按位相同、维度写错被数据库拒绝、embed／reembed 的登记与去重与重置、
// 现有三种任务的行为不变、合并排序的四种情形、reembed 覆盖用户域与项目域、
// 空间数上限、词面检索的 SQL 逐字节不变、每次 EmbedBatch 之后记一行调用日志。

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ykworm/yk-tako-mem/memory/internal/testdb"
	"github.com/Ykworm/yk-tako-mem/modelconfig"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// ── 假件 ─────────────────────────────────────────────────────────────────────

// fakeEmbedder 是假 embedding 客户端：每次都回同一组向量。
type fakeEmbedder struct {
	dim   int
	vec   []float32
	err   error
	calls int
}

func (f *fakeEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = append([]float32(nil), f.vec...)
	}
	return out, nil
}

func (f *fakeEmbedder) Dim() int { return f.dim }

// ── 脚手架 ───────────────────────────────────────────────────────────────────

// newVectorStore 起一个带向量臂的一次性库（vector 扩展 + 记忆表 + 登记表）。
func newVectorStore(t *testing.T, tune func(*Deps)) (*Service, *gorm.DB) {
	t.Helper()
	name, err := testdb.NewName()
	if err != nil {
		t.Fatal(err)
	}
	admin, err := gorm.Open(postgres.Open(testPGAdminDSN), &gorm.Config{})
	if err != nil {
		t.Fatalf("连 5433 失败（PG 需先起着）: %v", err)
	}
	if err := admin.Exec("CREATE DATABASE " + name).Error; err != nil {
		t.Fatalf("CREATE DATABASE %s: %v", name, err)
	}
	testdb.RegisterDrop(t, admin, name)
	db, err := gorm.Open(postgres.Open(testPGDSN(name)), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	// pgvector 扩展：向量表要它。少了它建表直接失败。
	if err := db.Exec("CREATE EXTENSION IF NOT EXISTS vector CASCADE").Error; err != nil {
		t.Fatalf("装 vector 扩展失败: %v", err)
	}
	if err := MigrateModels(db, "public"); err != nil {
		t.Fatal(err)
	}
	if err := EnsureMemoryViews(db, "public"); err != nil {
		t.Fatal(err)
	}
	if err := MigrateVectorSpaces(db, "public"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE TABLE IF NOT EXISTS runlog_entries (
		id text PRIMARY KEY, session_id text, seq bigint, run_id text, role text, text text, agent text, created_at timestamptz
	)`).Error; err != nil {
		t.Fatal(err)
	}
	d := testDeps()
	d.Index = NewPGVectorIndex(db, "public")
	if tune != nil {
		tune(&d)
	}
	svc, err := New(db, MemoryConfig{TenantID: "default", Workspace: "/tmp/ws-test", Extract: true, Recall: true}, d)
	if err != nil {
		t.Fatal(err)
	}
	return svc, db
}

// insertMemory 造一条记忆行（向量表的外键指向它）。
func insertMemory(t *testing.T, db *gorm.DB, id, tenantID, userID, workspace, scope, content string) {
	t.Helper()
	now := time.Now().UTC()
	err := db.Exec(`INSERT INTO memory_items
		(id, tenant_id, user_id, workspace, layer, scope, content, quote, state, source,
		 source_session_id, source_run_id, source_seq, created_at, updated_at)
		VALUES (?, ?, ?, ?, 'recall', ?, ?, '', 'active', 'user', '', '', 0, ?, ?)`,
		id, tenantID, userID, workspace, scope, content, now, now).Error
	if err != nil {
		t.Fatalf("插记忆行 %s 失败: %v", id, err)
	}
}

// hnswIndexes 列这个库里所有 HNSW 索引（索引名 → 表名）。
func hnswIndexes(t *testing.T, db *gorm.DB) map[string]string {
	t.Helper()
	var rows []struct {
		IndexName string
		TableName string
	}
	if err := db.Raw(`SELECT indexname AS index_name, tablename AS table_name
	                    FROM pg_indexes
	                   WHERE schemaname = 'public' AND indexdef LIKE '%hnsw%'`).Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, r := range rows {
		out[r.IndexName] = r.TableName
	}
	return out
}

// ── 建空间 ───────────────────────────────────────────────────────────────────

func TestEnsureSpaceIdempotentAndDimMismatch(t *testing.T) {
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	spec := SpaceSpec{
		SpaceID: modelconfig.SpaceID("openai/emb", "https://gw.example.com/v1"),
		Ref:     "openai/emb", BaseURL: "https://gw.example.com/v1", Dim: 4,
	}
	info, err := EnsureSpace(ctx, db, "public", spec)
	if err != nil {
		t.Fatalf("建空间失败: %v", err)
	}
	if info.SpaceID != spec.SpaceID || info.Dim != 4 {
		t.Fatalf("空间信息 = %+v", info)
	}
	if info.TableName != "memory_vec_"+spec.SpaceID {
		t.Fatalf("空间表名 = %q", info.TableName)
	}
	// 幂等：再来一次原样返回。
	again, err := EnsureSpace(ctx, db, "public", spec)
	if err != nil {
		t.Fatalf("重复建空间失败: %v", err)
	}
	if again.SpaceID != info.SpaceID || again.Dim != info.Dim {
		t.Fatalf("重复建空间返回 %+v want %+v", again, info)
	}
	// 登记表里仍然只有一行。
	var n int64
	if err := db.Raw(`SELECT count(*) FROM memory_embedding_spaces WHERE space_id = ?`, spec.SpaceID).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("登记表行数 = %d want 1", n)
	}
	// 维度不同 → 报错、**不覆盖**。
	other := spec
	other.Dim = 8
	if _, err := EnsureSpace(ctx, db, "public", other); !errors.Is(err, ErrSpaceDimMismatch) {
		t.Fatalf("维度不同的建空间 = %v want ErrSpaceDimMismatch", err)
	}
	var dim int
	if err := db.Raw(`SELECT dim FROM memory_embedding_spaces WHERE space_id = ?`, spec.SpaceID).Scan(&dim).Error; err != nil {
		t.Fatal(err)
	}
	if dim != 4 {
		t.Fatalf("登记表的维度被改成了 %d want 4", dim)
	}
}

func TestEnsureSpaceConcurrentBuildsOnce(t *testing.T) {
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	spec := SpaceSpec{
		SpaceID: modelconfig.SpaceID("openai/emb", "https://gw.example.com/v1"),
		Ref:     "openai/emb", BaseURL: "https://gw.example.com/v1", Dim: 4,
	}
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = EnsureSpace(ctx, db, "public", spec)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("并发建空间第 %d 个失败: %v", i, err)
		}
	}
	var n int64
	if err := db.Raw(`SELECT count(*) FROM memory_embedding_spaces WHERE space_id = ?`, spec.SpaceID).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("登记表行数 = %d want 1", n)
	}
	idx := hnswIndexes(t, db)
	if len(idx) != 1 {
		t.Fatalf("HNSW 索引数 = %d want 1（%v）", len(idx), idx)
	}
}

func TestTwoSpacesDifferentDimsEachHasIndex(t *testing.T) {
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	a := SpaceSpec{SpaceID: modelconfig.SpaceID("openai/a", "https://a/v1"), Ref: "openai/a", BaseURL: "https://a/v1", Dim: 4}
	b := SpaceSpec{SpaceID: modelconfig.SpaceID("openai/b", "https://b/v1"), Ref: "openai/b", BaseURL: "https://b/v1", Dim: 8}
	if _, err := EnsureSpace(ctx, db, "public", a); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureSpace(ctx, db, "public", b); err != nil {
		t.Fatal(err)
	}
	idx := hnswIndexes(t, db)
	if len(idx) != 2 {
		t.Fatalf("HNSW 索引数 = %d want 2（%v）", len(idx), idx)
	}
	if idx["memory_vec_"+a.SpaceID+"_hnsw"] != "memory_vec_"+a.SpaceID {
		t.Fatalf("空间 A 的索引 = %v", idx)
	}
	if idx["memory_vec_"+b.SpaceID+"_hnsw"] != "memory_vec_"+b.SpaceID {
		t.Fatalf("空间 B 的索引 = %v", idx)
	}
	// 两张空间表的列维度不同。
	var dimA, dimB int
	if err := db.Raw(`SELECT atttypmod FROM pg_attribute WHERE attrelid = 'memory_vec_` + a.SpaceID + `'::regclass AND attname = 'embedding'`).Scan(&dimA).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Raw(`SELECT atttypmod FROM pg_attribute WHERE attrelid = 'memory_vec_` + b.SpaceID + `'::regclass AND attname = 'embedding'`).Scan(&dimB).Error; err != nil {
		t.Fatal(err)
	}
	if dimA != 4 || dimB != 8 {
		t.Fatalf("两张表的列维度 = %d / %d want 4 / 8", dimA, dimB)
	}
}

func TestMaxSpacesLimit(t *testing.T) {
	t.Setenv(MaxSpacesEnv, "1")
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	a := SpaceSpec{SpaceID: modelconfig.SpaceID("openai/a", "https://a/v1"), Ref: "openai/a", BaseURL: "https://a/v1", Dim: 4}
	b := SpaceSpec{SpaceID: modelconfig.SpaceID("openai/b", "https://b/v1"), Ref: "openai/b", BaseURL: "https://b/v1", Dim: 4}
	if _, err := EnsureSpace(ctx, db, "public", a); err != nil {
		t.Fatalf("第一个空间应建得成: %v", err)
	}
	// 到了上限 → 新的空间被拒。
	if _, err := EnsureSpace(ctx, db, "public", b); !errors.Is(err, ErrTooManySpaces) {
		t.Fatalf("超上限建空间 = %v want ErrTooManySpaces", err)
	}
	// 已经在用的空间不受影响。
	if _, err := EnsureSpace(ctx, db, "public", a); err != nil {
		t.Fatalf("已在用的空间应还能建: %v", err)
	}
}

// ── 向量存取 ─────────────────────────────────────────────────────────────────

func TestVectorRoundTripBitIdentical(t *testing.T) {
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	idx := NewPGVectorIndex(db, "public")
	spec := SpaceSpec{SpaceID: modelconfig.SpaceID("openai/emb", "https://a/v1"), Ref: "openai/emb", BaseURL: "https://a/v1", Dim: 3}
	if _, err := EnsureSpace(ctx, db, "public", spec); err != nil {
		t.Fatal(err)
	}
	insertMemory(t, db, "mem_rt", "default", "u_test", "", MemoryScopeUser, "周六凌晨发布")
	vec := []float32{0.1, -2.5, 3.4028235e38}
	if err := idx.Put(ctx, spec.SpaceID, []VectorRow{{ItemID: "mem_rt", Vector: vec}}); err != nil {
		t.Fatalf("写向量失败: %v", err)
	}
	var raw string
	if err := db.Raw(`SELECT embedding::text FROM memory_vec_` + spec.SpaceID + ` WHERE memory_item_id = 'mem_rt'`).Scan(&raw).Error; err != nil {
		t.Fatal(err)
	}
	got := parseVectorText(t, raw)
	if len(got) != len(vec) {
		t.Fatalf("读回 %d 维 want %d（原文 %s）", len(got), len(vec), raw)
	}
	for i := range vec {
		if math.Float32bits(got[i]) != math.Float32bits(vec[i]) {
			t.Fatalf("第 %d 个分量读回 %v want %v（原文 %s）", i, got[i], vec[i], raw)
		}
	}
}

func TestVectorDimMismatchRejectedByDatabase(t *testing.T) {
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	idx := NewPGVectorIndex(db, "public")
	spec := SpaceSpec{SpaceID: modelconfig.SpaceID("openai/emb", "https://a/v1"), Ref: "openai/emb", BaseURL: "https://a/v1", Dim: 4}
	if _, err := EnsureSpace(ctx, db, "public", spec); err != nil {
		t.Fatal(err)
	}
	insertMemory(t, db, "mem_bad", "default", "u_test", "", MemoryScopeUser, "维度写错")
	err := idx.Put(ctx, spec.SpaceID, []VectorRow{{ItemID: "mem_bad", Vector: make([]float32, 8)}})
	if err == nil {
		t.Fatal("期望数据库拒绝维度不符的向量")
	}
	if !strings.Contains(err.Error(), "dimension") {
		t.Fatalf("报错里没有 dimension：%v", err)
	}
	t.Logf("维度写错的真实报错：%v", err)
}

// parseVectorText 解析 PG 的向量文本形式 "[0.1,-2.5]"。
func parseVectorText(t *testing.T, raw string) []float32 {
	t.Helper()
	raw = strings.TrimSpace(raw)
	raw = strings.TrimPrefix(raw, "[")
	raw = strings.TrimSuffix(raw, "]")
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]float32, 0, len(parts))
	for _, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 32)
		if err != nil {
			t.Fatalf("解析向量分量 %q 失败: %v", p, err)
		}
		out = append(out, float32(f))
	}
	return out
}

// ── 任务登记 ─────────────────────────────────────────────────────────────────

func TestVectorJobRegistrationDedupAndReset(t *testing.T) {
	svc, db := newVectorStore(t, nil)
	ctx := context.Background()
	const spaceID = "0123456789abcdef"
	if err := svc.RegisterEmbedJob(ctx, "t1", "u1", "mem_1", spaceID); err != nil {
		t.Fatal(err)
	}
	// 重复登记 → 复用同一行。
	if err := svc.RegisterEmbedJob(ctx, "t1", "u1", "mem_1", spaceID); err != nil {
		t.Fatal(err)
	}
	var n int64
	if err := db.Raw(`SELECT count(*) FROM memory_jobs WHERE dedup_key = ?`, "embed:mem_1:"+spaceID).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("embed 任务行数 = %d want 1", n)
	}
	// failed → 再登记 → 重置成 pending（次数归零、下次可捡时间是现在、错误清掉）。
	if err := db.Exec(`UPDATE memory_jobs SET status = 'failed', attempts = 2, last_error = '上次失败'
	                     WHERE dedup_key = ?`, "embed:mem_1:"+spaceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterEmbedJob(ctx, "t1", "u1", "mem_1", spaceID); err != nil {
		t.Fatal(err)
	}
	var job MemoryJob
	if err := db.Raw(`SELECT id, status, attempts, last_error FROM memory_jobs WHERE dedup_key = ?`,
		"embed:mem_1:"+spaceID).Scan(&job).Error; err != nil {
		t.Fatal(err)
	}
	if job.Status != MemoryJobStatusPending || job.Attempts != 0 || job.LastError != "" {
		t.Fatalf("failed 的 embed 任务再登记后 = %+v（want pending/0/空）", job)
	}
	// done → 再登记 → 不动。
	if err := db.Exec(`UPDATE memory_jobs SET status = 'done', attempts = 1 WHERE dedup_key = ?`,
		"embed:mem_1:"+spaceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterEmbedJob(ctx, "t1", "u1", "mem_1", spaceID); err != nil {
		t.Fatal(err)
	}
	if err := db.Raw(`SELECT id, status, attempts FROM memory_jobs WHERE dedup_key = ?`,
		"embed:mem_1:"+spaceID).Scan(&job).Error; err != nil {
		t.Fatal(err)
	}
	if job.Status != MemoryJobStatusDone || job.Attempts != 1 {
		t.Fatalf("done 的 embed 任务再登记后 = %+v（want done/1）", job)
	}
}

func TestExistingJobKindsUnchanged(t *testing.T) {
	svc, db := newVectorStore(t, nil)
	ctx := context.Background()
	key := "postrun:run_1"
	id1, err := svc.RegisterMemoryJob(ctx, MemoryJobSpec{
		TenantID: "t1", UserID: "u1", Kind: MemoryJobKindPostrun, DedupKey: &key,
	})
	if err != nil {
		t.Fatal(err)
	}
	id2, err := svc.RegisterMemoryJob(ctx, MemoryJobSpec{
		TenantID: "t1", UserID: "u1", Kind: MemoryJobKindPostrun, DedupKey: &key,
	})
	if err != nil {
		t.Fatal(err)
	}
	if id1 != id2 {
		t.Fatalf("同 dedup_key 登记两次拿到不同 id：%s / %s", id1, id2)
	}
	// 老任务失败了，再登记**不动**（新的重置规矩只管 embed / reembed）。
	if err := db.Exec(`UPDATE memory_jobs SET status = 'failed', attempts = 3 WHERE dedup_key = ?`, key).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RegisterMemoryJob(ctx, MemoryJobSpec{
		TenantID: "t1", UserID: "u1", Kind: MemoryJobKindPostrun, DedupKey: &key,
	}); err != nil {
		t.Fatal(err)
	}
	var old struct {
		Status   string
		Attempts int
	}
	if err := db.Raw(`SELECT status, attempts FROM memory_jobs WHERE dedup_key = ?`, key).Scan(&old).Error; err != nil {
		t.Fatal(err)
	}
	if old.Status != MemoryJobStatusFailed || old.Attempts != 3 {
		t.Fatalf("老任务再登记后 = %s/%d want failed/3", old.Status, old.Attempts)
	}
}

func TestReembedCoversUserAndWorkspaceScopes(t *testing.T) {
	svc, db := newVectorStore(t, nil)
	ctx := context.Background()
	insertMemory(t, db, "mem_user", "t1", "u1", "", MemoryScopeUser, "个人事实")
	insertMemory(t, db, "mem_ws", "t1", "u1", "p1", MemoryScopeWorkspace, "项目事实")
	insertMemory(t, db, "mem_other", "t1", "u2", "", MemoryScopeUser, "别人的事实")
	svc.deps.Workspaces = func(ctx context.Context, tenantID, userID string) ([]string, error) {
		return []string{"p1"}, nil
	}
	const spaceID = "0123456789abcdef"
	if _, err := EnsureSpace(ctx, db, "public", SpaceSpec{SpaceID: spaceID, Ref: "openai/emb", Dim: 4}); err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterReembedJob(ctx, "t1", "u1", spaceID); err != nil {
		t.Fatal(err)
	}
	job := MemoryJob{ID: "mj_test", TenantID: "t1", UserID: "u1", Kind: MemoryJobKindReembed, TargetID: spaceID}
	if err := svc.processReembedJob(ctx, &job); err != nil {
		t.Fatalf("跑补算任务失败: %v", err)
	}
	var ids []string
	if err := db.Raw(`SELECT target_id FROM memory_jobs WHERE kind = 'embed' ORDER BY target_id`).Scan(&ids).Error; err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || ids[0] != "mem_user" || ids[1] != "mem_ws" {
		t.Fatalf("补算登记了 %v want [mem_user mem_ws]", ids)
	}
}

func TestEmbedJobGivesUpWhenSpaceChanged(t *testing.T) {
	svc, db := newVectorStore(t, nil)
	ctx := context.Background()
	insertMemory(t, db, "mem_x", "t1", "u1", "", MemoryScopeUser, "换模型了")
	// 这位用户配的 embedding 属于另一个空间（他换了模型）。
	svc.deps.Embedder = func(ctx context.Context, tenantID, userID string) (EmbeddingClient, EmbeddingIdentity, bool, error) {
		return &fakeEmbedder{dim: 4, vec: []float32{1, 0, 0, 0}},
			EmbeddingIdentity{Ref: "openai/other", BaseURL: "https://other/v1"}, true, nil
	}
	const spaceID = "0123456789abcdef"
	if _, err := EnsureSpace(ctx, db, "public", SpaceSpec{SpaceID: spaceID, Ref: "openai/emb", Dim: 4}); err != nil {
		t.Fatal(err)
	}
	key := "embed:mem_x:" + spaceID
	job := MemoryJob{ID: "mj_1", TenantID: "t1", UserID: "u1", Kind: MemoryJobKindEmbed, TargetID: "mem_x", DedupKey: &key}
	if err := svc.processEmbedJob(ctx, &job); err != nil {
		t.Fatalf("空间不符时应直接完成，不该报错: %v", err)
	}
	var n int64
	if err := db.Raw(`SELECT count(*) FROM memory_vec_` + spaceID).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("空间表里多了 %d 行（不该写进别的空间）", n)
	}
}

// ── 合并排序 ─────────────────────────────────────────────────────────────────

func TestMergeSearchRowsOrdering(t *testing.T) {
	row := func(id string) memoryBM25Row { return memoryBM25Row{ID: id} }
	// ① 只有一条词面候选时，它和向量第一名并列在最前。
	merged := mergeSearchRows([]memoryBM25Row{row("a")}, []VectorHit{{ItemID: "b"}},
		map[string]memoryBM25Row{"b": row("b")})
	if len(merged) != 2 {
		t.Fatalf("合并后 %d 条 want 2", len(merged))
	}
	if merged[0].MergedScore != merged[1].MergedScore {
		t.Fatalf("一条词面 + 一条向量应并列：%v vs %v", merged[0].MergedScore, merged[1].MergedScore)
	}
	// ② 两路分数全相同时排序结果仍确定（同样输入 → 同样输出）。
	again := mergeSearchRows([]memoryBM25Row{row("a")}, []VectorHit{{ItemID: "b"}},
		map[string]memoryBM25Row{"b": row("b")})
	if again[0].ID != merged[0].ID || again[1].ID != merged[1].ID {
		t.Fatalf("同输入两次排序不同：%v / %v", again, merged)
	}
	// ③ 两路都命中的条目排在只命中一路的前面。
	merged = mergeSearchRows([]memoryBM25Row{row("a"), row("b")}, []VectorHit{{ItemID: "b"}, {ItemID: "c"}},
		map[string]memoryBM25Row{"b": row("b"), "c": row("c")})
	if merged[0].ID != "b" {
		t.Fatalf("两路都命中的应排第一，实际 %v", idsOf(merged))
	}
	if len(merged[0].Sources) != 2 {
		t.Fatalf("第一名的来源路 = %v want 两路", merged[0].Sources)
	}
	// ④ 只沾了边儿的弱词面匹配拿不到满分（相对分 < 1）。
	merged = mergeSearchRows([]memoryBM25Row{row("a"), row("weak")}, []VectorHit{{ItemID: "b"}},
		map[string]memoryBM25Row{"b": row("b")})
	if merged[0].RelativeScore != 1 {
		t.Fatalf("第一名相对分 = %v want 1", merged[0].RelativeScore)
	}
	for _, m := range merged {
		if m.ID == "weak" && m.RelativeScore >= 1 {
			t.Fatalf("只沾边儿的弱词面匹配拿了满分：%+v", m)
		}
	}
}

func idsOf(rows []memorySearchRow) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.ID)
	}
	return out
}

// ── 词面 SQL 逐字节不变 ──────────────────────────────────────────────────────

// TestLexicalSQLUnchanged 把词面检索的 SQL 钉住：与加向量臂之前逐字节相同
// （表名前的 schema 前缀由连接的 schema 改写器加，不在这句里）。
func TestLexicalSQLUnchanged(t *testing.T) {
	svc, _ := newVectorStore(t, nil)
	ctx := withPrincipal(context.Background(), testOwner)
	where, args := svc.memoryVisibilityClause(ctx, memoryBM25Active, time.Time{})
	want := `
SELECT m.id, m.scope, m.layer, m.state, m.content, m.quote, m.created_at,
       m.left_active_at, m.removed_at, m.expires_at,
       paradedb.score(m.id) AS score,
       ` + "(SELECT NULL::timestamptz)" + ` AS evidence_at
  FROM recall_items m
 WHERE m.id @@@ paradedb.boolean(should => ARRAY(
        SELECT paradedb.term('content', token)
          FROM paradedb.tokenize('{"type": "chinese_lindera"}'::jsonb, ?::text)
         WHERE token ~ '\S'))
   AND ` + `(tenant_id = ? AND ((scope = 'user' AND (? = '' OR user_id = ?)) OR (scope = 'workspace' AND workspace = ?)))
   AND (m.expires_at IS NULL OR m.expires_at > now()) AND m.state = 'active'` + `
 ORDER BY score DESC, evidence_at DESC NULLS LAST, m.id DESC
 LIMIT ?`
	got := bm25MemorySQL("(SELECT NULL::timestamptz)", where)
	if got != want {
		t.Fatalf("词面检索的 SQL 变了：\n got: %q\nwant: %q", got, want)
	}
	// 参数顺序也不变：租户、人、人、项目。
	wantArgs := []any{"default", "u_test", "u_test", ""}
	if fmt.Sprint(args) != fmt.Sprint(wantArgs) {
		t.Fatalf("词面检索的参数 = %v want %v", args, wantArgs)
	}
}

// ── 调用日志出口 ─────────────────────────────────────────────────────────────

func TestCallsRecordedAfterEmbedBatch(t *testing.T) {
	var calls []ModelCall
	svc, _ := newVectorStore(t, nil)
	svc.deps.Calls = func(c ModelCall) { calls = append(calls, c) }
	emb := &fakeEmbedder{dim: 4, vec: []float32{1, 0, 0, 0}}
	call := embedCall{TenantID: "t1", UserID: "u1", Ident: EmbeddingIdentity{
		Ref: "deepseek/embed", BaseURL: "https://gw.example.com/v1", Dim: 4,
		Level: "user", KeyFP: "fp1234567890",
	}}
	if _, err := svc.embedTexts(context.Background(), emb, call, []string{"你好"}, "memory_job", "mj_1"); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 1 {
		t.Fatalf("记了 %d 行 want 1", len(calls))
	}
	got := calls[0]
	if got.Purpose != "embedding" || got.Origin != "memory_job" || got.JobID != "mj_1" {
		t.Fatalf("调用行 = %+v", got)
	}
	if !got.OK || got.ErrCode != "" {
		t.Fatalf("调用行成败 = %+v", got)
	}
	if got.PromptTokens != len("你好")/2 {
		t.Fatalf("估算 token = %d want %d", got.PromptTokens, len("你好")/2)
	}
	if got.DurationMS < 0 {
		t.Fatalf("耗时 = %d", got.DurationMS)
	}
	// 失败也要记一行（ErrCode 有值）。
	emb.err = errors.New("boom")
	if _, err := svc.embedTexts(context.Background(), emb, call, []string{"你好"}, "memory_job", "mj_2"); err == nil {
		t.Fatal("期望报错")
	}
	if len(calls) != 2 || calls[1].OK || calls[1].ErrCode == "" {
		t.Fatalf("失败那行 = %+v", calls)
	}
}

// TestCallsCarryIdentityAndLevel 钉住 M7 要的那几列：谁调的、用的哪一级配置、哪把密钥的指纹。
//
// 级别与指纹是**宿主**在递 EmbeddingIdentity 时给上的（内核自己不知道）。
func TestCallsCarryIdentityAndLevel(t *testing.T) {
	var calls []ModelCall
	svc, _ := newVectorStore(t, nil)
	svc.deps.Calls = func(c ModelCall) { calls = append(calls, c) }
	emb := &fakeEmbedder{dim: 4, vec: []float32{1, 0, 0, 0}}
	call := embedCall{TenantID: "t1", UserID: "u1", Ident: EmbeddingIdentity{
		Ref: "deepseek/embed", BaseURL: "https://gw.example.com/v1", Dim: 4,
		Level: "org", KeyFP: "fp-9876",
	}}
	if _, err := svc.embedTexts(context.Background(), emb, call, []string{"你好"}, "memory_query", ""); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 1 {
		t.Fatalf("记了 %d 行 want 1", len(calls))
	}
	got := calls[0]
	if got.TenantID != "t1" || got.UserID != "u1" {
		t.Fatalf("租户/用户 = %q/%q", got.TenantID, got.UserID)
	}
	if got.Level != "org" || got.KeyFP != "fp-9876" {
		t.Fatalf("级别/指纹 = %q/%q", got.Level, got.KeyFP)
	}
	if got.Ref != "deepseek/embed" {
		t.Fatalf("引用 = %q", got.Ref)
	}
	if got.Purpose != "embedding" || got.Origin != "memory_query" {
		t.Fatalf("用途/来源 = %q/%q", got.Purpose, got.Origin)
	}
}

// ── 离开 active 时删向量 ─────────────────────────────────────────────────────

func TestVectorsDeletedWhenLeavingActive(t *testing.T) {
	svc, db := newVectorStore(t, nil)
	ctx := context.Background()
	spec := SpaceSpec{SpaceID: modelconfig.SpaceID("openai/emb", "https://a/v1"), Ref: "openai/emb", BaseURL: "https://a/v1", Dim: 4}
	if _, err := EnsureSpace(ctx, db, "public", spec); err != nil {
		t.Fatal(err)
	}
	insertMemory(t, db, "mem_go", "default", "u_test", "", MemoryScopeUser, "要走的一条")
	if err := NewPGVectorIndex(db, "public").Put(ctx, spec.SpaceID,
		[]VectorRow{{ItemID: "mem_go", Vector: []float32{1, 0, 0, 0}}}); err != nil {
		t.Fatal(err)
	}
	var n int64
	if err := db.Raw(`SELECT count(*) FROM memory_vec_` + spec.SpaceID).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("向量行数 = %d want 1", n)
	}
	// 离开 active → 向量删掉。
	if err := svc.RemoveMemoryItem(ctx, "mem_go"); err != nil {
		t.Fatal(err)
	}
	if err := db.Raw(`SELECT count(*) FROM memory_vec_` + spec.SpaceID).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("离开 active 后向量行数 = %d want 0", n)
	}
}
