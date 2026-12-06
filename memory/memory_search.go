package memory

// 本文件：pipeline 记忆的**读侧检索**（doc/65 §4.4）——BM25 召回查询、master 的
// search_memory 工具、as_of 现实回放、include_history 双向链。
//
// 与旧 ILIKE 召回（recall.go 旧实现，已随旧表结构退役）的三个区别：
//
//  1. **Go 侧零切词**：query 整句交给 pg_search 的 paradedb.tokenize（chinese_lindera），
//     切出的词以 boolean should（OR）组合；`@@@` 左边是键列 id，不是索引名。
//  2. **可见性走统一谓词**（memoryVisibilitySQL）：user 行跨项目可见、workspace 行只在本项目。
//     没有身份的调用（单测）退回启动配置的租户、放开 user 维度——生产路径总有身份。
//  3. **排序按 BM25 score**（再按证据时间、id），不是命中词数。
//
// **为什么不是 doc/65 初稿的 paradedb.match**：2026-11-10 实跑发现 lindera 把词间空格
// 切成 " " token 且索引收录它——match 整句 OR 匹配时，任何带空白的查询都命中所有含空格
// 的行（「zzzqqqxyz 无命中探针」命中全库）。所以查询侧先 tokenize、滤掉纯空白 token
// （`token ~ '\S'`），再 boolean should 组合。分词仍在扩展内做，OR 宽召回与 score 排序不变。
//
// BM25 是**词面**检索：「周末」不会命中「周六」。错误文案、注释与文档都不许把词法说成语义。

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/components/tool/utils"
)

// searchMemoryToolName 是 master 的主动查询工具名（只挂 master；子代理在
// dropMemoryAndSearchTools 处剔掉）。
const searchMemoryToolName = "search_memory"

// searchMemoryChainDepth 是 include_history 沿 superseded_by 走链的深度上限
// （doc/65 §4.4：链遍历必须有 visited 集合与深度上限防环）。
const searchMemoryChainDepth = 8

// memoryBM25Row 是 BM25 命中的一行（score 只参与排序，不透出给模型）。
type memoryBM25Row struct {
	ID        string
	Scope     string
	Layer     string
	State     string
	Content   string
	Quote     string
	CreatedAt time.Time
	LeftAt    *time.Time `gorm:"column:left_active_at"`
	RemovedAt *time.Time
	ExpiresAt *time.Time
	// EvidenceAt 是证据时间（runlog_entries.created_at，按 source_run_id+source_seq 关联）。
	// 取不到证据的行是 NULL——排序放最后（NULLS LAST）。
	EvidenceAt *time.Time
	Score      float64
}

// memoryBM25Mode 区分两种查询谓词。
type memoryBM25Mode int

const (
	// memoryBM25Active 只查 active 且未过期（每回合召回与 search_memory 默认）。
	memoryBM25Active memoryBM25Mode = iota
	// memoryBM25AsOf 现实回放：现实区间覆盖 as_of 的行（含已 superseded/removed/archived
	// 的历史行——当时它们还在现实里）。
	memoryBM25AsOf
)

// bm25MemoryRows 是召回与 search_memory 共用的 BM25 查询（doc/65 §4.4）。
//
// ORDER BY score DESC, 证据时间 DESC, id DESC（doc/65 §4.4）；证据时间取不到的行
// 排在同分最后（NULLS LAST）。resident 不进普通检索——查询打 recall_items 视图。
func (s *Service) bm25MemoryRows(ctx context.Context, query string, limit int, mode memoryBM25Mode, asOf time.Time) ([]memoryBM25Row, error) {
	if limit <= 0 {
		limit = 10
	}
	// 可见性与状态谓词：**与向量检索共用同一份**（memoryVisibilityClause）。
	// 片段与参数顺序与今天逐字节相同——词面这一路不能因为加了向量臂就变。
	where, whereArgs := s.memoryVisibilityClause(ctx, mode, asOf)
	args := append([]any{query}, whereArgs...)
	args = append(args, limit)
	evidenceSQL := `(SELECT NULL::timestamptz)`
	if s.deps.Runlog != nil {
		evidenceSQL = s.deps.Runlog.EvidenceColumnSQL()
	}
	var rows []memoryBM25Row
	err := s.db.WithContext(ctx).Raw(bm25MemorySQL(evidenceSQL, where), args...).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// bm25MemorySQL 是词面检索的 SQL 形状。
//
// 抽成函数是为了有一条**对照测试**：这句必须与今天（加向量臂之前）逐字节相同——
// 表名前的 schema 前缀由连接的 schema 改写器加，不在这句里。
// 可见性与状态谓词由调用方给（memoryVisibilityClause，与向量检索共用同一份）。
func bm25MemorySQL(evidenceSQL, where string) string {
	return `
SELECT m.id, m.scope, m.layer, m.state, m.content, m.quote, m.created_at,
       m.left_active_at, m.removed_at, m.expires_at,
       paradedb.score(m.id) AS score,
       ` + evidenceSQL + ` AS evidence_at
  FROM recall_items m
 WHERE m.id @@@ paradedb.boolean(should => ARRAY(
        SELECT paradedb.term('content', token)
          FROM paradedb.tokenize('` + memoryTokenizerJSON + `'::jsonb, ?::text)
         WHERE token ~ '\S'))
   AND ` + where + `
 ORDER BY score DESC, evidence_at DESC NULLS LAST, m.id DESC
 LIMIT ?`
}

// ── search_memory 工具（只挂 master）─────────────────────────────────────────

// searchMemoryDesc 是 search_memory 的说明文案。0 命中是正常结果——文案要明说，
// 不然模型会把「没查到」当成工具坏了。
const searchMemoryDesc = `按关键词检索长期记忆（recall 层；resident 层每场必见，不进检索）。
query 是检索词或短语（整句交给词法检索，不是语义搜索——换个说法的词可能查不到）。
0 命中是正常结果，说明没有相关记忆。
命中后只复述条目／原话里有的事实；没有的细节（几点、适用范围）就说没登记过。这是在查已有记忆，不要再 ask_user 补范围，也不要把 scope 标签（user／workspace）扩写成用户没说过的断言。`

// searchMemoryInput 是 search_memory 的入参。
type searchMemoryInput struct {
	Query          string `json:"query" jsonschema:"description=检索词或短语；整句交给词法检索"`
	AsOf           string `json:"as_of,omitempty" jsonschema:"description=RFC3339 时点；传了就查该时点仍成立的记忆（现实回放）"`
	IncludeHistory bool   `json:"include_history,omitempty" jsonschema:"description=true 时沿替代链取历史（含被替代/删除的行）"`
	Limit          int    `json:"limit,omitempty" jsonschema:"description=最多返回几条，默认 10，上限 20"`
}

// newSearchMemoryTool 造 master 的 search_memory 工具（doc/65 §4.4）。
func newSearchMemoryTool(store *Service) (tool.BaseTool, error) {
	return utils.InferTool(searchMemoryToolName, searchMemoryDesc, func(ctx context.Context, in searchMemoryInput) (string, error) {
		query := strings.TrimSpace(in.Query)
		if query == "" {
			return "错误：query 是空的——没有检索词就没法查。", nil
		}
		limit := in.Limit
		if limit <= 0 {
			limit = 10
		}
		if limit > 20 {
			limit = 20
		}
		mode := memoryBM25Active
		var asOf time.Time
		if raw := strings.TrimSpace(in.AsOf); raw != "" {
			t, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				return fmt.Sprintf("错误：as_of 解析不了（要 RFC3339，如 2026-11-10T00:00:00Z）：%q", raw), nil
			}
			mode = memoryBM25AsOf
			asOf = t
		}
		rows, err := store.memorySearchRows(ctx, query, limit, mode, asOf)
		if err != nil {
			return "", fmt.Errorf("检索记忆：%w", err)
		}
		if len(rows) == 0 {
			return "没有命中的记忆。", nil
		}
		var b strings.Builder
		for _, r := range rows {
			b.WriteString(renderSearchMemoryRow(r.memoryBM25Row))
			if in.IncludeHistory {
				chain, err := store.memoryHistoryChain(ctx, r.ID, searchMemoryChainDepth)
				if err != nil {
					return "", fmt.Errorf("取历史链：%w", err)
				}
				for _, h := range chain {
					b.WriteString("  └ " + renderSearchMemoryRow(h))
				}
			}
		}
		return b.String(), nil
	})
}

// renderSearchMemoryRow 渲染一条命中（带状态与日期，模型要能判断新旧）。
func renderSearchMemoryRow(r memoryBM25Row) string {
	var b strings.Builder
	b.WriteString("- [" + r.Layer + "/" + r.Scope + " · " + r.State + "] " + memoryItemDate(r.CreatedAt) + " " + r.Content)
	if r.Quote != "" {
		b.WriteString("（原话：" + clipMemoryText(r.Quote, memoryQuoteCap) + "）")
	}
	if r.State == MemoryStateSuperseded && r.LeftAt != nil {
		b.WriteString("（被替代于 " + memoryItemDate(*r.LeftAt) + "）")
	}
	if r.State == MemoryStateRemoved && r.RemovedAt != nil {
		b.WriteString("（删除于 " + memoryItemDate(*r.RemovedAt) + "）")
	}
	if r.ExpiresAt != nil {
		b.WriteString("（有效期至 " + memoryItemDate(*r.ExpiresAt) + "）")
	}
	b.WriteString("\n")
	return b.String()
}

// memoryHistoryChain 沿 superseded_by **双向**取链：后继方向（本行指向谁）与前驱方向
// （谁指向本行）。visited 集合防环、深度上限防长链（doc/65 §4.4）。跨层指针照走
// （可以走到常驻行），常驻行本身不参与 BM25 普通检索。
func (s *Service) memoryHistoryChain(ctx context.Context, rootID string, depth int) ([]memoryBM25Row, error) {
	visited := map[string]bool{rootID: true}
	var out []memoryBM25Row
	frontier := []string{rootID}
	for d := 0; d < depth && len(frontier) > 0; d++ {
		var next []string
		for _, id := range frontier {
			// 后继：本行 superseded_by 指向的行。
			var succID *string
			if err := s.db.WithContext(ctx).Raw(
				`SELECT superseded_by FROM memory_items WHERE id = ?`, id).Scan(&succID).Error; err != nil {
				return nil, err
			}
			if succID != nil && *succID != "" && !visited[*succID] {
				visited[*succID] = true
				var row memoryBM25Row
				if err := s.db.WithContext(ctx).Raw(`
SELECT id, scope, layer, state, content, quote, created_at, left_active_at, removed_at, expires_at
  FROM memory_items WHERE id = ?`, *succID).Scan(&row).Error; err != nil {
					return nil, err
				}
				if row.ID != "" {
					out = append(out, row)
					next = append(next, row.ID)
				}
			}
			// 前驱：superseded_by 指向本行的行。
			var preds []memoryBM25Row
			if err := s.db.WithContext(ctx).Raw(`
SELECT id, scope, layer, state, content, quote, created_at, left_active_at, removed_at, expires_at
  FROM memory_items WHERE superseded_by = ?`, id).Scan(&preds).Error; err != nil {
				return nil, err
			}
			for _, p := range preds {
				if visited[p.ID] {
					continue
				}
				visited[p.ID] = true
				out = append(out, p)
				next = append(next, p.ID)
			}
		}
		frontier = next
	}
	return out, nil
}
