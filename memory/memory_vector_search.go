package memory

// 本文件：检索的**两路合并**（doc/109 §9.4；施工包 M6）。
//
// 两路：词面（pg_search 的 BM25）与向量（这个空间那张表的余弦近邻）。
// 候选取**并集**，按名次合并（RRF，常数 60，两路等权）——**不比分数**。
//
// 为什么按名次合：两路的分数量纲不同（BM25 原始分随语料大小变，向量分是余弦相似度），
// 比分数要么先归一（候选只有一条或全同分时归一没有意义，且永远把第一名记成满分），
// 要么调参（没有标注样本给用户自带的每一种 embedding 模型调权重）。按名次合不用管这些。
//
// **没配 embedding 的用户只有词面那一路**：SQL、排序、返回一个字节不变。

import (
	"context"
	"errors"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/Ykworm/yk-tako-mem/modelconfig"
)

// 向量那一路的固定口径（施工包 M6 §4.4–§4.5）。
const (
	// memoryVectorCandidates 是向量候选的条数（前 50）。
	memoryVectorCandidates = 50
	// memoryVectorThreshold 是向量那一路的相似度阈值。**只卡向量这一路**——
	// 只靠词面进来的不受影响（罕见标识符这类只在词面命中的条目照样查得到）。
	memoryVectorThreshold = 0.1
	// memoryLexicalCandidates 是合并时词面那一路取的条数（前 20）。
	memoryLexicalCandidates = 20
)

// memoryRRFK 是 RRF 的平滑常数（60）。Cormack、Clarke、Buettcher，SIGIR 2009；
// Elasticsearch／OpenSearch 的 RRF 通用值也是 60。
const memoryRRFK = 60

// 两路的名次词表。
const (
	searchSourceLexical = "lexical"
	searchSourceVector  = "vector"
)

// memorySearchRow 是一条检索命中（词面命中、向量命中，或两路都命中）。
type memorySearchRow struct {
	memoryBM25Row
	// MergedScore 是合并分（RRF）：各路 1 ÷ (60 + 名次) 之和。
	MergedScore float64
	// RelativeScore 是相对分：这一批第一名记 1.0。
	RelativeScore float64
	// Sources 是命中的路（按路序：lexical、vector）。
	Sources []string
	// LexRank / VecRank 是各路的名次（0 = 不在该路）。
	LexRank int
	VecRank int
}

// memoryVisibilityClause 返回可见性与状态谓词（SQL 片段 + 参数）。
//
// **词面检索与向量检索共用这一份**——两路的可见性口径必须完全一致
// （各写一套就会出现「向量看得见、词面看不见」这种没法解释的结果）。
// 片段里的表别名是 m（recall_items 的别名），向量那一路也用 m。
func (s *Service) memoryVisibilityClause(ctx context.Context, mode memoryBM25Mode, asOf time.Time) (string, []any) {
	// 身份两条通道（scope.go：dataScope 是笔记与长期记忆的读写范围）：HTTP 读口把身份放
	// dataScope（memoryContext），run 内 ctx 放 principal——谁在用谁，两通道在本仓库的路径上不相交。
	// scope=tenant 是管理员预览，放开 user 维度（与 memoryRecallFilter 同口径）。
	tenantID, userID, workspaceID := s.searchIDs(ctx)
	if tenantID == "" {
		tenantID = s.cfg.TenantID
	}
	// 可见性谓词：统一两分支；没有身份时放开 user 维度（与旧召回的无身份行为同形），
	// workspace 维度没有兜底来源——没身份就看不见 workspace 行。
	vis := `(tenant_id = ? AND ((scope = 'user' AND (? = '' OR user_id = ?)) OR (scope = 'workspace' AND workspace = ?)))`
	where := vis + `
   AND (m.expires_at IS NULL OR m.expires_at > now())`
	args := []any{tenantID, userID, userID, workspaceID}
	switch mode {
	case memoryBM25AsOf:
		// 现实区间 = [COALESCE(valid_from, created_at), LEAST(expires_at, left_active_at))。
		// left_active_at 是「首次离开 active」的时刻——对被替代的行它就是后继行的现实起点，
		// 对被删除的行就是删除时刻（doc/65 §4.4：现实终点由 expires_at 与后继行的现实起点推导）。
		where += `
   AND COALESCE(m.valid_from, m.created_at) <= ?
   AND COALESCE(m.expires_at, 'infinity'::timestamptz) > ?
   AND COALESCE(m.left_active_at, 'infinity'::timestamptz) > ?`
		args = append(args, asOf, asOf, asOf)
	default:
		where += ` AND m.state = 'active'`
	}
	return where, args
}

// memorySearchRows 是检索的**合并入口**：词面 + 向量两路取并集，按名次合并。
//
// 没有向量臂（没装 / 这位用户没配 embedding / 现实回放那一路）时只有词面那一路——
// SQL、排序、返回与今天逐字节相同。
func (s *Service) memorySearchRows(ctx context.Context, query string, limit int, mode memoryBM25Mode, asOf time.Time) ([]memorySearchRow, error) {
	emb, ident, hasVector, err := s.userEmbedder(ctx)
	if err != nil {
		// 解析 embedding 失败**不影响**词面那一路。
		log.Printf("memory vector: 解析 embedding 失败，退回纯词面：%v", err)
		hasVector = false
	}
	// 词面那一路取几条：有向量臂时取前 20（候选池大一点，合并才有意义），
	// 没有向量臂时**原样**取 limit —— SQL 与今天逐字节相同。
	lexLimit := limit
	if hasVector && lexLimit < memoryLexicalCandidates {
		lexLimit = memoryLexicalCandidates
	}
	lex, err := s.bm25MemoryRows(ctx, query, lexLimit, mode, asOf)
	if err != nil {
		return nil, err
	}
	rows := searchRowsFromLex(lex)
	if hasVector {
		tenantID, userID, _ := s.searchIDs(ctx)
		if tenantID == "" {
			tenantID = s.cfg.TenantID
		}
		vec, vecRows, verr := s.vectorCandidates(ctx, query, emb, ident, tenantID, userID, mode)
		if verr != nil {
			// 向量那一路出错不影响词面那一路（补算没做完时搜索不会变空）。
			log.Printf("memory vector: 取向量候选失败，退回纯词面：%v", verr)
		} else {
			rows = mergeSearchRows(lex, vec, vecRows)
		}
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

// searchRowsFromLex 把词面那一路的行包成合并结果（只有词面一路时用）。
func searchRowsFromLex(lex []memoryBM25Row) []memorySearchRow {
	out := make([]memorySearchRow, 0, len(lex))
	for i, r := range lex {
		out = append(out, memorySearchRow{
			memoryBM25Row: r,
			Sources:       []string{searchSourceLexical},
			LexRank:       i + 1,
		})
	}
	return out
}

// mergeSearchRows 把词面与向量两路候选取**并集**，按名次合并（RRF）。
//
// 每一条的分 = 它在各路里拿到的 1 ÷ (60 + 名次) 之和，没进那一路就不加。
// 排序：合并分降序 → 证据时间（取不到的行排最后）→ id 降序
// （后两级和今天词面检索的排序同款）。
func mergeSearchRows(lex []memoryBM25Row, vec []VectorHit, vecRows map[string]memoryBM25Row) []memorySearchRow {
	type acc struct {
		row     memoryBM25Row
		score   float64
		sources []string
		lexRank int
		vecRank int
	}
	accs := make(map[string]*acc, len(lex)+len(vec))
	order := make([]string, 0, len(lex)+len(vec))
	for i, r := range lex {
		a := accs[r.ID]
		if a == nil {
			a = &acc{row: r}
			accs[r.ID] = a
			order = append(order, r.ID)
		}
		a.score += 1.0 / float64(memoryRRFK+i+1)
		a.sources = append(a.sources, searchSourceLexical)
		a.lexRank = i + 1
	}
	for i, h := range vec {
		a := accs[h.ItemID]
		if a == nil {
			row, ok := vecRows[h.ItemID]
			if !ok {
				continue
			}
			a = &acc{row: row}
			accs[h.ItemID] = a
			order = append(order, h.ItemID)
		}
		a.score += 1.0 / float64(memoryRRFK+i+1)
		a.sources = append(a.sources, searchSourceVector)
		a.vecRank = i + 1
	}
	out := make([]memorySearchRow, 0, len(accs))
	for _, id := range order {
		a := accs[id]
		out = append(out, memorySearchRow{
			memoryBM25Row: a.row,
			MergedScore:   a.score,
			Sources:       a.sources,
			LexRank:       a.lexRank,
			VecRank:       a.vecRank,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].MergedScore != out[j].MergedScore {
			return out[i].MergedScore > out[j].MergedScore
		}
		ei, ej := out[i].EvidenceAt, out[j].EvidenceAt
		switch {
		case ei != nil && ej != nil:
			if !ei.Equal(*ej) {
				return ei.After(*ej)
			}
		case ei != nil:
			return true
		case ej != nil:
			return false
		}
		return out[i].ID > out[j].ID
	})
	// 相对分：这一批第一名记 1.0。
	if len(out) > 0 && out[0].MergedScore > 0 {
		top := out[0].MergedScore
		for i := range out {
			out[i].RelativeScore = out[i].MergedScore / top
		}
	}
	return out
}

// userEmbedder 取这位用户此刻生效的 embedding 客户端与它所属的空间身份。
//
// ok=false = 没配 embedding（LevelNone）或向量臂没装 → 只有词面那一路。
func (s *Service) userEmbedder(ctx context.Context) (EmbeddingClient, EmbeddingIdentity, bool, error) {
	if s == nil || s.deps.Index == nil || s.deps.Embedder == nil {
		return nil, EmbeddingIdentity{}, false, nil
	}
	tenantID, userID, _ := s.searchIDs(ctx)
	if tenantID == "" {
		tenantID = s.cfg.TenantID
	}
	if userID == "" {
		return nil, EmbeddingIdentity{}, false, nil
	}
	emb, ident, ok, err := s.deps.Embedder(ctx, tenantID, userID)
	if err != nil {
		return nil, EmbeddingIdentity{}, false, err
	}
	if !ok || emb == nil {
		return nil, EmbeddingIdentity{}, false, nil
	}
	return emb, ident, true, nil
}

// vectorCandidates 取向量那一路的候选（连同它们的整行）。
func (s *Service) vectorCandidates(ctx context.Context, query string, emb EmbeddingClient, ident EmbeddingIdentity, tenantID, userID string, mode memoryBM25Mode) ([]VectorHit, map[string]memoryBM25Row, error) {
	if mode != memoryBM25Active {
		// 现实回放那一路只有词面（向量只对 active 的行建）。
		return nil, nil, nil
	}
	vecs, err := s.embedTexts(ctx, emb, embedCall{
		TenantID: tenantID,
		UserID:   userID,
		Ident:    ident,
	}, []string{query}, "memory_query", "")
	if err != nil {
		return nil, nil, err
	}
	if len(vecs) == 0 || len(vecs[0]) == 0 {
		return nil, nil, nil
	}
	dim := emb.Dim()
	if dim <= 0 {
		dim = ident.Dim
	}
	if dim <= 0 {
		return nil, nil, errors.New("向量维度未知（embedding 客户端没有锁定维度）")
	}
	// 空间号：唯一来源 modelconfig.SpaceID（内核与宿主算出同一个值）。
	spaceID := modelconfig.SpaceID(ident.Ref, ident.BaseURL)
	// 登记表里还没有的空间也要能用——兜底建一个。
	if err := s.ensureSpace(ctx, spaceID, ident.Ref, ident.BaseURL, dim); err != nil {
		return nil, nil, err
	}
	where, args := s.memoryVisibilityClause(ctx, mode, time.Time{})
	hits, err := s.deps.Index.Search(ctx, VectorQuery{
		SpaceID:   spaceID,
		Vector:    vecs[0],
		Limit:     memoryVectorCandidates,
		Threshold: memoryVectorThreshold,
		WhereSQL:  where,
		Args:      args,
	})
	if err != nil {
		return nil, nil, err
	}
	if len(hits) == 0 {
		return nil, nil, nil
	}
	ids := make([]string, 0, len(hits))
	for _, h := range hits {
		ids = append(ids, h.ItemID)
	}
	rows, err := s.memoryRowsByIDs(ctx, ids, mode)
	if err != nil {
		return nil, nil, err
	}
	byID := make(map[string]memoryBM25Row, len(rows))
	for _, r := range rows {
		byID[r.ID] = r
	}
	// 缺口检测：这位用户在当前可见范围里有没有「这个空间还没有向量」的 active 记忆。
	s.noteVectorGap(ctx, spaceID)
	return hits, byID, nil
}

// ensureSpace 兜底建空间：登记表里还没有的空间也要能用（doc/109 §9.3）。
func (s *Service) ensureSpace(ctx context.Context, spaceID, ref, baseURL string, dim int) error {
	if s.deps.Index == nil {
		return errors.New("向量索引没有装配")
	}
	_, err := s.deps.Index.EnsureSpace(ctx, SpaceSpec{
		SpaceID: spaceID, Ref: ref, BaseURL: baseURL, Dim: dim,
	})
	return err
}

// memoryRowsByIDs 按 id 取整行（内容、证据时间）。可见性与状态谓词**同一份**。
func (s *Service) memoryRowsByIDs(ctx context.Context, ids []string, mode memoryBM25Mode) ([]memoryBM25Row, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, 0, len(ids)+4)
	for _, id := range ids {
		args = append(args, id)
	}
	where, whereArgs := s.memoryVisibilityClause(ctx, mode, time.Time{})
	args = append(args, whereArgs...)
	evidenceSQL := `(SELECT NULL::timestamptz)`
	if s.deps.Runlog != nil {
		evidenceSQL = s.deps.Runlog.EvidenceColumnSQL()
	}
	var rows []memoryBM25Row
	err := s.db.WithContext(ctx).Raw(`
SELECT m.id, m.scope, m.layer, m.state, m.content, m.quote, m.created_at,
       m.left_active_at, m.removed_at, m.expires_at,
       0::float8 AS score,
       `+evidenceSQL+` AS evidence_at
  FROM recall_items m
 WHERE m.id IN (`+ph+`)
   AND `+where+`
 ORDER BY m.id`, args...).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// noteVectorGap 检查这个空间里有没有「看得见但还没有向量」的 active 记忆。
// 有 → 登记一个 reembed 任务（同一个键，已有一条在排队就不重复登记）。本次照常返回。
func (s *Service) noteVectorGap(ctx context.Context, spaceID string) {
	if s.deps.Index == nil {
		return
	}
	table, err := spaceTableName(spaceID)
	if err != nil {
		return
	}
	where, args := s.memoryVisibilityClause(ctx, memoryBM25Active, time.Time{})
	var missing string
	err = s.db.WithContext(ctx).Raw(
		`SELECT m.id FROM recall_items m
		  WHERE `+where+`
		    AND m.id NOT IN (SELECT memory_item_id FROM `+s.tbl(table)+`)
		  LIMIT 1`, args...).Scan(&missing).Error
	if err != nil || missing == "" {
		return
	}
	tenantID, userID, _ := s.searchIDs(ctx)
	if tenantID == "" {
		tenantID = s.cfg.TenantID
	}
	if userID == "" {
		return
	}
	if err := s.RegisterReembedJob(ctx, tenantID, userID, spaceID); err != nil {
		log.Printf("memory vector: 登记补算任务失败（租户 %s 用户 %s 空间 %s）：%v", tenantID, userID, spaceID, err)
	}
}
