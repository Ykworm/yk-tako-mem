package memory

// 本文件：向量臂的**扫描映射**回归测试（列名 ↔ 结构体字段的 GORM DB 名对不上 → 那几列静默变零值）。
//
// 2026-12-06 活体验收发现：向量那一路对任何查询都返回 0 条。根因在 PGVectorIndex.Search——
//
//	SELECT v.memory_item_id, 1 - (v.embedding <=> ?::vector) AS score
//
// 第一列的列名是 `memory_item_id`，而 VectorHit.ItemID 的 GORM DB 名是 `item_id`
// （ItemID 经命名策略转成 item_id）。GORM 按 DB 名配列，认不出 `memory_item_id`
// → 那一列被**静默丢掉**（不报错）。`score` 恰好对得上，所以分数有值、id 恒为空串。
//
// 下游因此全废：vectorCandidates 把命中 id 收成 ids=[""] → memoryRowsByIDs 查不到整行 →
// mergeSearchRows 里 `if !ok { continue }` 把这条向量命中丢掉 → 向量那一路贡献 0 条。
//
// 本文件钉住这条映射：Search 必须把写入的记忆 id 原样带回来（不是空串），
// 并且阈值过滤、可见性过滤两件旧事照旧有效。

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/Ykworm/yk-tako-mem/modelconfig"
	"gorm.io/gorm/schema"
)

// TestVectorHitItemIDColumnMapping 把「ItemID ↔ memory_item_id」这条映射钉死。
//
// 删掉那个 gorm:"column:..." 标签不会让任何编译错误、任何单测失败——
// 只会让 Search 静默丢掉 id 那一列（分数照常有值）。这一条把映射本身断言住，
// 标签被摘掉时立刻红。
func TestVectorHitItemIDColumnMapping(t *testing.T) {
	s, err := schema.Parse(VectorHit{}, &sync.Map{}, schema.NamingStrategy{})
	if err != nil {
		t.Fatalf("解析 VectorHit 的 schema 失败: %v", err)
	}
	want := map[string]string{
		"ItemID": "memory_item_id",
		"Score":  "score",
	}
	for _, f := range s.Fields {
		if _, ok := want[f.Name]; !ok {
			continue
		}
		if f.DBName != want[f.Name] {
			t.Fatalf("字段 %s 的 GORM DB 名 = %q want %q（Search 的 SELECT 列名是 %q）",
				f.Name, f.DBName, want[f.Name], want[f.Name])
		}
		delete(want, f.Name)
	}
	for name := range want {
		t.Fatalf("VectorHit 里没有字段 %s", name)
	}
}

// vectorScanSpec 是本文件用的空间规格（3 维够用）。
func vectorScanSpec() SpaceSpec {
	return SpaceSpec{
		SpaceID: modelconfig.SpaceID("openai/emb", "https://a/v1"),
		Ref:     "openai/emb",
		BaseURL: "https://a/v1",
		Dim:     3,
	}
}

// TestVectorSearchReturnsItemID 是本文件的主回归：Search 必须带回写入的那条记忆 id。
//
// 坏代码上这一条红：hits[0].ItemID == ""（GORM 把 memory_item_id 那一列丢了）。
func TestVectorSearchReturnsItemID(t *testing.T) {
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	idx := NewPGVectorIndex(db, "public")
	spec := vectorScanSpec()
	if _, err := EnsureSpace(ctx, db, "public", spec); err != nil {
		t.Fatal(err)
	}
	insertMemory(t, db, "mem_probe", "default", "u_test", "", MemoryScopeUser, "周六凌晨发布")
	if err := idx.Put(ctx, spec.SpaceID, []VectorRow{{ItemID: "mem_probe", Vector: []float32{1, 0, 0}}}); err != nil {
		t.Fatalf("写向量失败: %v", err)
	}
	hits, err := idx.Search(ctx, VectorQuery{
		SpaceID:   spec.SpaceID,
		Vector:    []float32{1, 0, 0},
		Limit:     50,
		Threshold: 0.1,
		WhereSQL:  "1 = 1",
	})
	if err != nil {
		t.Fatalf("Search 失败: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("命中条数 = %d want 1（内容 %+v）", len(hits), hits)
	}
	if hits[0].ItemID != "mem_probe" {
		t.Fatalf("命中的 id = %q want %q（空串说明 GORM 没把 memory_item_id 那一列对上 ItemID）",
			hits[0].ItemID, "mem_probe")
	}
	if math.Abs(hits[0].Score-1) > 1e-6 {
		t.Fatalf("命中分 = %v want 1（余弦相似度）", hits[0].Score)
	}
}

// TestVectorSearchThresholdStillFilters 阈值过滤照旧有效：相似度低于阈值的进不来。
func TestVectorSearchThresholdStillFilters(t *testing.T) {
	_, db := newVectorStore(t, nil)
	ctx := context.Background()
	idx := NewPGVectorIndex(db, "public")
	spec := vectorScanSpec()
	if _, err := EnsureSpace(ctx, db, "public", spec); err != nil {
		t.Fatal(err)
	}
	// mem_hi 与查询同向（余弦 1）；mem_lo 正交（余弦 0）。
	insertMemory(t, db, "mem_hi", "default", "u_test", "", MemoryScopeUser, "同向")
	insertMemory(t, db, "mem_lo", "default", "u_test", "", MemoryScopeUser, "正交")
	if err := idx.Put(ctx, spec.SpaceID, []VectorRow{
		{ItemID: "mem_hi", Vector: []float32{1, 0, 0}},
		{ItemID: "mem_lo", Vector: []float32{0, 1, 0}},
	}); err != nil {
		t.Fatalf("写向量失败: %v", err)
	}
	// 阈值 0.5：正交那条（相似度 0）进不来。
	hits, err := idx.Search(ctx, VectorQuery{
		SpaceID:   spec.SpaceID,
		Vector:    []float32{1, 0, 0},
		Limit:     50,
		Threshold: 0.5,
		WhereSQL:  "1 = 1",
	})
	if err != nil {
		t.Fatalf("Search 失败: %v", err)
	}
	if len(hits) != 1 || hits[0].ItemID != "mem_hi" {
		t.Fatalf("阈值 0.5 的命中 = %+v want 只有 mem_hi", hits)
	}
	// 阈值放到 -1：两条都进得来（证明上一步是被阈值卡掉的，不是被别的东西卡掉的）。
	hits, err = idx.Search(ctx, VectorQuery{
		SpaceID:   spec.SpaceID,
		Vector:    []float32{1, 0, 0},
		Limit:     50,
		Threshold: -1,
		WhereSQL:  "1 = 1",
	})
	if err != nil {
		t.Fatalf("Search 失败: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("阈值 -1 的命中条数 = %d want 2（内容 %+v）", len(hits), hits)
	}
}

// TestVectorSearchVisibilityStillFilters 可见性过滤照旧有效：看不见的行进不来。
//
// 用的是**生产那一份**可见性片段（svc.memoryVisibilityClause），不是手抄的 SQL——
// 两路共用同一份是这个包的承诺，测手抄的片段证明不了它没被改坏。
func TestVectorSearchVisibilityStillFilters(t *testing.T) {
	svc, db := newVectorStore(t, nil)
	ctx := withPrincipal(context.Background(), principal{TenantID: "default", UserID: "u_test"})
	idx := NewPGVectorIndex(db, "public")
	spec := vectorScanSpec()
	if _, err := EnsureSpace(ctx, db, "public", spec); err != nil {
		t.Fatal(err)
	}
	insertMemory(t, db, "mem_mine", "default", "u_test", "", MemoryScopeUser, "我看得见的")
	insertMemory(t, db, "mem_other", "default", "u_other", "", MemoryScopeUser, "别人看得见的")
	if err := idx.Put(ctx, spec.SpaceID, []VectorRow{
		{ItemID: "mem_mine", Vector: []float32{1, 0, 0}},
		{ItemID: "mem_other", Vector: []float32{1, 0, 0}},
	}); err != nil {
		t.Fatalf("写向量失败: %v", err)
	}
	where, args := svc.memoryVisibilityClause(ctx, memoryBM25Active, time.Time{})
	hits, err := idx.Search(ctx, VectorQuery{
		SpaceID:   spec.SpaceID,
		Vector:    []float32{1, 0, 0},
		Limit:     50,
		Threshold: 0.1,
		WhereSQL:  where,
		Args:      args,
	})
	if err != nil {
		t.Fatalf("Search 失败: %v", err)
	}
	if len(hits) != 1 || hits[0].ItemID != "mem_mine" {
		t.Fatalf("可见性过滤后的命中 = %+v want 只有 mem_mine", hits)
	}
}

// TestVectorArmReturnsHitForDifferentWording 是这个包对外承诺的能力的端到端自检：
// **换个说法能查到**——记忆正文与查询用不同的说法，向量那一路仍要把它捞回来，
// 并且它要真的出现在合并结果里（不是只停在中间那一步）。
//
// 走的是生产链路的同一段：用户级 embedding → 向量候选 → 合并。
// 假 embedding 客户端对任何文本都回同一个向量（语义相近的模拟）。
func TestVectorArmReturnsHitForDifferentWording(t *testing.T) {
	svc, db := newVectorStore(t, func(d *Deps) {
		d.Embedder = func(ctx context.Context, tenantID, userID string) (EmbeddingClient, EmbeddingIdentity, bool, error) {
			return &fakeEmbedder{dim: 3, vec: []float32{1, 0, 0}},
				EmbeddingIdentity{Ref: "openai/emb", BaseURL: "https://a/v1", Dim: 3}, true, nil
		}
	})
	ctx := withPrincipal(context.Background(), principal{TenantID: "default", UserID: "u_test"})
	spec := vectorScanSpec()
	if _, err := EnsureSpace(ctx, db, "public", spec); err != nil {
		t.Fatal(err)
	}
	// 记忆正文「周六凌晨发布」；查询用的是另一种说法「周末深夜上线」。
	insertMemory(t, db, "mem_launch", "default", "u_test", "", MemoryScopeUser, "周六凌晨发布")
	idx := NewPGVectorIndex(db, "public")
	if err := idx.Put(ctx, spec.SpaceID, []VectorRow{{ItemID: "mem_launch", Vector: []float32{1, 0, 0}}}); err != nil {
		t.Fatalf("写向量失败: %v", err)
	}
	emb, ident, ok, err := svc.userEmbedder(ctx)
	if err != nil {
		t.Fatalf("取 embedding 失败: %v", err)
	}
	if !ok {
		t.Fatal("这位用户配了 embedding，却没取到")
	}
	hits, rows, err := svc.vectorCandidates(ctx, "周末深夜上线", emb, ident, "default", "u_test", memoryBM25Active)
	if err != nil {
		t.Fatalf("取向量候选失败: %v", err)
	}
	if len(hits) != 1 || hits[0].ItemID != "mem_launch" {
		t.Fatalf("向量候选 = %+v want 只有 mem_launch", hits)
	}
	if _, ok := rows["mem_launch"]; !ok {
		t.Fatalf("向量命中的整行没取回来（rows = %+v）", rows)
	}
	// 合并结果里必须有它，且来源路是 vector。
	merged := mergeSearchRows(nil, hits, rows)
	if len(merged) != 1 || merged[0].ID != "mem_launch" {
		t.Fatalf("合并结果 = %+v want 只有 mem_launch", merged)
	}
	found := false
	for _, src := range merged[0].Sources {
		if src == searchSourceVector {
			found = true
		}
	}
	if !found {
		t.Fatalf("合并结果的来源路 = %v want 含 %q", merged[0].Sources, searchSourceVector)
	}
}
