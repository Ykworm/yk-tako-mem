package memory

// 本文件：记忆的**向量臂**——索引空间、向量存取（doc/109 §9.2–§9.3；施工包 M6）。
//
// 一个索引空间 = 用「同一个引用 + 同一个地址」的 embedding 模型算出来的一整批向量的存放处。
// PG 里一个空间就是**一张表** memory_vec_<空间号>（列 vector(N)，N 在建表时定死），
// 外加同一步建好的 HNSW 索引。key 不同、模型地址相同 → 共用一个空间（key 不影响向量）。
//
// **空间号只有一个来源**：modelconfig.SpaceID(ref, baseUrl) = sha256(ref + "\n" + baseUrl)
// 的前 16 位十六进制。内核与宿主都调它——不许两边各写一份 sha256（按人算会让同组织两个
// 用同一模型的人落进两张表，空间就散了）。
//
// 查的就是这个空间那张表，SQL 里没有空间过滤——查哪张表就是哪个空间，漏写的可能从结构上不存在。

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
)

// MaxVectorDim 是能建 HNSW 索引的维度上限。
//
// 2026-12-06 在开发库实跑（tmp/109-tako-mem/实测-pgvector维度上限.md）：
//
//	vector(2000)  + hnsw  成功
//	vector(2001)  + hnsw  ERROR: column cannot have more than 2000 dimensions for hnsw index
//	halfvec(4000) + hnsw  成功（但 halfvec 是 float16，往返不是按位相同——本段不做）
//
// halfvec 出路已实测可行，留着给用户拍板；本段只用 vector（float32）一条路。
const MaxVectorDim = 2000

// MaxSpacesEnv 是空间数上限的环境变量名（默认 DefaultMaxSpaces）。
// 防的是有人乱填地址建出一堆表。
const MaxSpacesEnv = "TAKO_MEMORY_MAX_SPACES"

// DefaultMaxSpaces 是空间数上限的默认值。
const DefaultMaxSpaces = 64

// spaceTablePrefix 是空间表名的前缀。表名 = 前缀 + 空间号（16 位十六进制）。
const spaceTablePrefix = "memory_vec_"

// spaceIndexKindHNSW 是登记表里 index_kind 的值：建了 HNSW 索引。
const spaceIndexKindHNSW = "hnsw"

// spaceRegistryTable 是索引空间登记表的名字（memory 拥有）。
const spaceRegistryTable = "memory_embedding_spaces"

// 向量臂的错误分类。
var (
	// ErrSpaceDimTooLarge 是维度超过能建索引的上限（121009）。
	ErrSpaceDimTooLarge = errors.New("embedding 维度超过能建索引的上限")
	// ErrSpaceDimMismatch 是同一个空间两次实测的维度不同——不覆盖既有空间。
	ErrSpaceDimMismatch = errors.New("索引空间的维度与既有登记不一致")
	// ErrTooManySpaces 是空间数到了上限而这是一个新空间（121009）。
	ErrTooManySpaces = errors.New("索引空间数到了上限")
)

// ── 端口与规格 ───────────────────────────────────────────────────────────────

// EmbeddingClient 是 embedding 客户端的方法集。
// *Embedder（embedding.go）已经实现了它——宿主给的就是那一份。
type EmbeddingClient interface {
	// EmbedBatch 批量取向量：返回与 texts 等长同序的向量。
	EmbedBatch(ctx context.Context, texts []string) ([][]float32, error)
	// Dim 是已锁定的维度（0 = 未锁定）。
	Dim() int
}

// EmbeddingIdentity 是这份 embedding 的身份：它属于哪个索引空间。
//
// Ref 与 BaseURL 一起决定空间号（modelconfig.SpaceID）；Dim 是实测出来的维度。
//
// Level 与 KeyFP 是**宿主**填的：内核拿不到「这一刻生效的是哪一级配置、哪一把密钥」
// （那两样在宿主的模型配置真源那边）。调用日志要这两样（doc/109 §7.6），
// 宿主在递进来的时候一并给上。
type EmbeddingIdentity struct {
	Ref     string
	BaseURL string
	Dim     int
	// Level 是生效级别（user / org / instance）。
	Level string
	// KeyFP 是密钥指纹。**指纹，不是密钥**。
	KeyFP string
}

// EmbedderSource 给一位用户取他此刻生效的 embedding 客户端与它所属的索引空间身份。
//
// ok=false = 这位用户没配 embedding（LevelNone）：调用方退回纯词面检索，行为与今天一致。
type EmbedderSource func(ctx context.Context, tenantID, userID string) (EmbeddingClient, EmbeddingIdentity, bool, error)

// SpacesPort 回答「这个租户里谁在用 embedding、都在哪些空间」。
//
// 写一条 scope='workspace' 的记忆时，要给**每个正在用的空间**各补一份向量
// （施工包 M6 §「什么时候补向量」第 2 行）：触发这次写入的人的空间 ∪ 组织级 embedding 的空间
// ∪ 本租户里每一位自己填了 embedding 的成员的空间。
type SpacesPort interface {
	// EmbeddingSpaces 列这个租户里正在用 embedding 的空间。actorUserID 是触发这次写入的人：
	// 他的空间一定要在列表里（他刚配的 embedding 也要立刻能用）。去重与上限由调用方做。
	EmbeddingSpaces(ctx context.Context, tenantID, actorUserID string) ([]SpaceInfo, error)
}

// WorkspaceLister 列一位用户可见的项目 id。
//
// 补算任务要把项目域的记忆一起补：用户自己的 scope='user' 行 + 他可见的每个项目里的
// scope='workspace' 行（施工包 M6 §「什么时候补向量」第 3 行）。
type WorkspaceLister func(ctx context.Context, tenantID, userID string) ([]string, error)

// SpaceSpec 是一个索引空间的规格。
type SpaceSpec struct {
	// SpaceID 是空间号（modelconfig.SpaceID 算出来的 16 位十六进制）。
	SpaceID string
	// Ref 是 embedding 模型引用。
	Ref string
	// BaseURL 是向量真正算出来时用的那个地址。
	BaseURL string
	// Dim 是向量维度。建表时定死。
	Dim int
}

// SpaceInfo 是登记表里的一行（memory_embedding_spaces）。
type SpaceInfo struct {
	SpaceID   string
	Ref       string
	BaseURL   string
	Dim       int
	TableName string
	IndexKind string
	CreatedAt time.Time
}

// VectorRow 是一条记忆在一个空间里的向量。
type VectorRow struct {
	ItemID string
	Vector []float32
}

// VectorQuery 是一次向量检索。
type VectorQuery struct {
	// SpaceID 是查哪张表——查哪张表就是哪个空间。
	SpaceID string
	// Vector 是查询向量。
	Vector []float32
	// Limit 是候选上限（第一包取前 50）。
	Limit int
	// Threshold 只卡向量这一路：余弦相似度低于它的不进候选；只靠词面进来的不受影响。
	Threshold float64
	// WhereSQL / Args 是可见性与状态谓词——**与词面检索同一份**
	// （内核的 memoryVisibilityClause 生成；两路各写一套就会出现「向量看得见、词面看不见」）。
	WhereSQL string
	Args     []any
}

// VectorHit 是一条向量命中。
//
// ItemID 的列名标签是**必须的**：Search 的 SELECT 取的是 `v.memory_item_id`，
// 而 ItemID 经 GORM 命名策略转成的 DB 名是 `item_id`——对不上，GORM 会把那一列
// **静默丢掉**（不报错、分数照常有值、id 恒为空串），下游整条向量命中就没了。
// 同包的 memoryBM25Row 处理同类问题用的是同一个约定（gorm:"column:..."）。
type VectorHit struct {
	ItemID string `gorm:"column:memory_item_id"`
	Score  float64
}

// VectorIndex 是「向量落在哪」。第一包只有 PG 一份实现。
type VectorIndex interface {
	// EnsureSpace 保证这个空间存在（表连同索引一起建），幂等。
	EnsureSpace(ctx context.Context, spec SpaceSpec) (SpaceInfo, error)
	// Put 写一批向量（同一条记忆在同一空间里至多一份）。
	Put(ctx context.Context, spaceID string, rows []VectorRow) error
	// Delete 删掉这些记忆在这个空间里的向量。
	Delete(ctx context.Context, spaceID string, itemIDs []string) error
	// Search 按余弦相似度取候选。
	Search(ctx context.Context, q VectorQuery) ([]VectorHit, error)
}

// ── 空间号与表名 ─────────────────────────────────────────────────────────────

var spaceIDRe = regexp.MustCompile(`^[0-9a-f]{16}$`)

// spaceTableName 拼空间表名：memory_vec_ + 16 位十六进制。
//
// 拼进 SQL 之前必须过这一道——空间号本身是哈希，这里再多守一道（施工包 M6 §4.2）。
func spaceTableName(spaceID string) (string, error) {
	if !spaceIDRe.MatchString(spaceID) {
		return "", fmt.Errorf("空间号 %q 不合法（要 16 位十六进制）", spaceID)
	}
	return spaceTablePrefix + spaceID, nil
}

// qualifyTable 拼 schema 前缀。schema 空（SQLite）时返回裸名。
func qualifyTable(schemaName, table string) string {
	if schemaName == "" {
		return table
	}
	return schemaName + "." + table
}

// MaxSpaces 返回空间数上限。环境变量优先，默认 DefaultMaxSpaces。
func MaxSpaces() int {
	raw := strings.TrimSpace(os.Getenv(MaxSpacesEnv))
	if raw == "" {
		return DefaultMaxSpaces
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return DefaultMaxSpaces
	}
	return n
}

// ── 登记表 ───────────────────────────────────────────────────────────────────

// MigrateVectorSpaces 建索引空间登记表（memory_embedding_spaces）。
//
// **只在 PG 形态建**：向量臂和 Redpanda 一样不在 durable（SQLite）形态里（施工包 §8）。
// 空间表本身不在这里建——维度要实测出来才知道，由 EnsureSpace 在运行期建。
func MigrateVectorSpaces(db *gorm.DB, schemaName string) error {
	if db == nil {
		return nil
	}
	if db.Dialector != nil && db.Dialector.Name() != "postgres" {
		return nil
	}
	name, err := NormalizeSchema(schemaName)
	if err != nil {
		return err
	}
	if err := db.Exec("CREATE SCHEMA IF NOT EXISTS " + name).Error; err != nil {
		return err
	}
	return db.Exec(`CREATE TABLE IF NOT EXISTS ` + qualifyTable(name, spaceRegistryTable) + ` (
		space_id   text PRIMARY KEY,
		ref        text NOT NULL,
		base_url   text NOT NULL,
		dim        int NOT NULL,
		table_name text NOT NULL,
		index_kind text NOT NULL,
		created_at timestamptz NOT NULL
	)`).Error
}

// spaceRegistry 是登记表（memory_embedding_spaces）的读写。
type spaceRegistry struct {
	db     *gorm.DB
	schema string
}

func newSpaceRegistry(db *gorm.DB, schema string) *spaceRegistry {
	return &spaceRegistry{db: db, schema: schema}
}

// Get 读登记表里的一行。没有这行 → found=false。
//
// 登记表**不在**（向量臂没装 / 迁移没跑）→ found=false，不是错误：
// 「这张表没有」与「这张表里没有这一行」对调用方是一回事。
func (r *spaceRegistry) Get(ctx context.Context, spaceID string) (SpaceInfo, bool, error) {
	if r == nil || r.db == nil {
		return SpaceInfo{}, false, nil
	}
	if !spaceTableExists(r.db.WithContext(ctx), r.schema, spaceRegistryTable) {
		return SpaceInfo{}, false, nil
	}
	return getSpaceRow(r.db.WithContext(ctx), r.schema, spaceID)
}

// List 列登记表里的全部空间（按创建时间）。
//
// 登记表不在 → 空列表（不是错误）：向量臂没装的时候，删向量与清库都不该因此失败。
func (r *spaceRegistry) List(ctx context.Context) ([]SpaceInfo, error) {
	if r == nil || r.db == nil {
		return nil, nil
	}
	if !spaceTableExists(r.db.WithContext(ctx), r.schema, spaceRegistryTable) {
		return nil, nil
	}
	var out []SpaceInfo
	err := r.db.WithContext(ctx).Raw(
		`SELECT space_id, ref, base_url, dim, table_name, index_kind, created_at
		   FROM ` + qualifyTable(r.schema, spaceRegistryTable) + `
		  ORDER BY created_at, space_id`).Scan(&out).Error
	return out, err
}

// Count 列登记表里的空间数（上限检查用）。
func (r *spaceRegistry) Count(ctx context.Context) (int, error) {
	if r == nil || r.db == nil {
		return 0, nil
	}
	if !spaceTableExists(r.db.WithContext(ctx), r.schema, spaceRegistryTable) {
		return 0, nil
	}
	var n int64
	err := r.db.WithContext(ctx).Raw(
		`SELECT count(*) FROM ` + qualifyTable(r.schema, spaceRegistryTable)).Scan(&n).Error
	return int(n), err
}

// spaceTableExists 报告这张表在不在（登记表、空间表都可能不在：
// 向量臂没装、库被恢复、表被误删）。
func spaceTableExists(db *gorm.DB, schema, table string) bool {
	if db == nil {
		return false
	}
	var reg string
	if err := db.Raw(`SELECT COALESCE(to_regclass(?)::text, '')`, qualifyTable(schema, table)).Scan(&reg).Error; err != nil {
		return false
	}
	return reg != ""
}

func getSpaceRow(db *gorm.DB, schema, spaceID string) (SpaceInfo, bool, error) {
	var info SpaceInfo
	err := db.Raw(
		`SELECT space_id, ref, base_url, dim, table_name, index_kind, created_at
		   FROM `+qualifyTable(schema, spaceRegistryTable)+`
		  WHERE space_id = ?`, spaceID).Scan(&info).Error
	if err != nil {
		return SpaceInfo{}, false, err
	}
	if info.SpaceID == "" {
		return SpaceInfo{}, false, nil
	}
	return info, true, nil
}

func countSpaceRows(db *gorm.DB, schema string) (int, error) {
	var n int64
	err := db.Raw(`SELECT count(*) FROM ` + qualifyTable(schema, spaceRegistryTable)).Scan(&n).Error
	return int(n), err
}

func registerSpaceRow(db *gorm.DB, schema string, info SpaceInfo) error {
	return db.Exec(
		`INSERT INTO `+qualifyTable(schema, spaceRegistryTable)+
			` (space_id, ref, base_url, dim, table_name, index_kind, created_at)
		  VALUES (?, ?, ?, ?, ?, ?, ?)
		  ON CONFLICT (space_id) DO NOTHING`,
		info.SpaceID, info.Ref, info.BaseURL, info.Dim, info.TableName, info.IndexKind, info.CreatedAt).Error
}

// ── EnsureSpace ──────────────────────────────────────────────────────────────

// EnsureSpace 保证一个索引空间存在：登记表 + 空间表 + HNSW 索引，**一笔事务**做完，幂等。
//
// 顺序（施工包 M6 §4.2）：
//  1. 事务级 advisory lock——两个副本同时第一次见到同一个模型时排队，一个建，另一个等它提交后直接用；
//  2. CREATE TABLE IF NOT EXISTS 空间表（列 vector(维度)）；
//  3. CREATE INDEX IF NOT EXISTS HNSW 索引；
//  4. 写登记表。**已登记且维度相同 → 原样返回；维度不同 → 报错、不覆盖**（记一条错误日志交给运维）。
//
// 空间数上限（MaxSpacesEnv，默认 64）：登记表行数到了上限、而这一格是一个**新**的空间 → 拒绝
// （ErrTooManySpaces）。已经在用的空间不受影响。
func EnsureSpace(ctx context.Context, db *gorm.DB, schemaName string, spec SpaceSpec) (SpaceInfo, error) {
	if db == nil {
		return SpaceInfo{}, errors.New("没有数据库连接，建不了索引空间")
	}
	if spec.Dim <= 0 {
		return SpaceInfo{}, fmt.Errorf("空间 %s 的维度不合法（%d）", spec.SpaceID, spec.Dim)
	}
	if spec.Dim > MaxVectorDim {
		return SpaceInfo{}, fmt.Errorf("%w：实测 %d 维，pgvector 的 vector 类型建 HNSW 最多 %d 维",
			ErrSpaceDimTooLarge, spec.Dim, MaxVectorDim)
	}
	table, err := spaceTableName(spec.SpaceID)
	if err != nil {
		return SpaceInfo{}, err
	}
	var info SpaceInfo
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// ① 串行：同一空间号的事务排队。
		if err := tx.Exec(`SELECT pg_advisory_xact_lock(hashtext('memory_space:' || ?))`, spec.SpaceID).Error; err != nil {
			return err
		}
		// ② 登记表里已有的？
		existing, found, err := getSpaceRow(tx, schemaName, spec.SpaceID)
		if err != nil {
			return err
		}
		if found {
			if existing.Dim != spec.Dim {
				log.Printf("memory vector: 空间 %s 已登记为 %d 维，这次实测 %d 维——不覆盖既有空间（引用 %s 地址 %s）",
					spec.SpaceID, existing.Dim, spec.Dim, existing.Ref, existing.BaseURL)
				return fmt.Errorf("%w：空间 %s 已登记为 %d 维，这次实测 %d 维",
					ErrSpaceDimMismatch, spec.SpaceID, existing.Dim, spec.Dim)
			}
			// 仍然确保表与索引在（库被恢复、表被误删时自愈）。
			if err := createSpaceTable(tx, schemaName, table, spec.Dim); err != nil {
				return err
			}
			if err := createSpaceIndex(tx, schemaName, table); err != nil {
				return err
			}
			info = existing
			return nil
		}
		// ③ 新空间：先过空间数上限。
		count, err := countSpaceRows(tx, schemaName)
		if err != nil {
			return err
		}
		if limit := MaxSpaces(); count >= limit {
			return fmt.Errorf("%w：已经有 %d 个索引空间（上限 %d，改 %s 可调）",
				ErrTooManySpaces, count, limit, MaxSpacesEnv)
		}
		if err := createSpaceTable(tx, schemaName, table, spec.Dim); err != nil {
			return err
		}
		if err := createSpaceIndex(tx, schemaName, table); err != nil {
			return err
		}
		created := time.Now().UTC()
		info = SpaceInfo{
			SpaceID:   spec.SpaceID,
			Ref:       spec.Ref,
			BaseURL:   spec.BaseURL,
			Dim:       spec.Dim,
			TableName: table,
			IndexKind: spaceIndexKindHNSW,
			CreatedAt: created,
		}
		return registerSpaceRow(tx, schemaName, info)
	})
	if err != nil {
		return SpaceInfo{}, err
	}
	return info, nil
}

// createSpaceTable 建空间表：列的维度在建表时就定死，以后不需要「换索引」。
func createSpaceTable(tx *gorm.DB, schema, table string, dim int) error {
	return tx.Exec(`CREATE TABLE IF NOT EXISTS ` + qualifyTable(schema, table) + ` (
		memory_item_id text PRIMARY KEY REFERENCES ` + qualifyTable(schema, "memory_items") + `(id) ON DELETE CASCADE,
		embedding      vector(` + strconv.Itoa(dim) + `) NOT NULL,
		created_at     timestamptz NOT NULL
	)`).Error
}

// createSpaceIndex 建 HNSW 索引：余弦距离（vector_cosine_ops）。
//
// 索引名**不带 schema 前缀**——PG 的 CREATE INDEX 不认带 schema 的索引名
// （索引落在表所在的 schema 里；带前缀会报 syntax error at or near "."）。
func createSpaceIndex(tx *gorm.DB, schema, table string) error {
	return tx.Exec(`CREATE INDEX IF NOT EXISTS ` + table + "_hnsw" +
		` ON ` + qualifyTable(schema, table) + ` USING hnsw (embedding vector_cosine_ops)`).Error
}

// ── PG 一份向量索引实现 ──────────────────────────────────────────────────────

// PGVectorIndex 是 PG 一份向量索引实现（第一包只有这一份）。
//
// 空间表在同一个 database 里（与 memory_items 同库同事务，doc/109 §9.1 装配①）。
type PGVectorIndex struct {
	db     *gorm.DB
	schema string
}

// NewPGVectorIndex 造 PG 一份向量索引。schema 空 = public。
func NewPGVectorIndex(db *gorm.DB, schema string) *PGVectorIndex {
	if schema == "" {
		schema = "public"
	}
	return &PGVectorIndex{db: db, schema: schema}
}

// EnsureSpace 建空间（表 + 索引 + 登记），幂等。
func (p *PGVectorIndex) EnsureSpace(ctx context.Context, spec SpaceSpec) (SpaceInfo, error) {
	return EnsureSpace(ctx, p.db, p.schema, spec)
}

// Put 写一批向量。一条记忆在一个空间里至多一份（主键冲突就覆盖）。
func (p *PGVectorIndex) Put(ctx context.Context, spaceID string, rows []VectorRow) error {
	if p == nil || p.db == nil {
		return errors.New("向量索引没有装配")
	}
	if len(rows) == 0 {
		return nil
	}
	table, err := spaceTableName(spaceID)
	if err != nil {
		return err
	}
	return p.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, r := range rows {
			if r.ItemID == "" {
				continue
			}
			lit, err := vectorLiteral(r.Vector)
			if err != nil {
				return err
			}
			if err := tx.Exec(`INSERT INTO `+qualifyTable(p.schema, table)+
				` (memory_item_id, embedding, created_at)
				  VALUES (?, ?::vector, now())
				  ON CONFLICT (memory_item_id) DO UPDATE
				  SET embedding = EXCLUDED.embedding, created_at = EXCLUDED.created_at`,
				r.ItemID, lit).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// Delete 删掉这些记忆在这个空间里的向量。
func (p *PGVectorIndex) Delete(ctx context.Context, spaceID string, itemIDs []string) error {
	if p == nil || p.db == nil {
		return errors.New("向量索引没有装配")
	}
	if len(itemIDs) == 0 {
		return nil
	}
	table, err := spaceTableName(spaceID)
	if err != nil {
		return err
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(itemIDs)), ",")
	args := make([]any, 0, len(itemIDs))
	for _, id := range itemIDs {
		args = append(args, id)
	}
	return p.db.WithContext(ctx).Exec(
		`DELETE FROM `+qualifyTable(p.schema, table)+` WHERE memory_item_id IN (`+ph+`)`, args...).Error
}

// Search 按余弦相似度取候选。
//
// 可见性与状态谓词由调用方给（**与词面检索同一份**）；阈值只卡这一路。
// JOIN 的是 recall_items 视图（layer='recall'）——与词面检索读的是同一个集合。
func (p *PGVectorIndex) Search(ctx context.Context, q VectorQuery) ([]VectorHit, error) {
	if p == nil || p.db == nil {
		return nil, errors.New("向量索引没有装配")
	}
	if len(q.Vector) == 0 {
		return nil, nil
	}
	table, err := spaceTableName(q.SpaceID)
	if err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	lit, err := vectorLiteral(q.Vector)
	if err != nil {
		return nil, err
	}
	where := strings.TrimSpace(q.WhereSQL)
	if where == "" {
		where = "1 = 1"
	}
	args := []any{lit}
	args = append(args, q.Args...)
	args = append(args, lit, q.Threshold, lit, limit)
	var hits []VectorHit
	err = p.db.WithContext(ctx).Raw(
		`SELECT v.memory_item_id, 1 - (v.embedding <=> ?::vector) AS score
		   FROM `+qualifyTable(p.schema, table)+` v
		   JOIN `+qualifyTable(p.schema, "recall_items")+` m ON m.id = v.memory_item_id
		  WHERE `+where+`
		    AND (1 - (v.embedding <=> ?::vector)) >= ?
		  ORDER BY v.embedding <=> ?::vector
		  LIMIT ?`, args...).Scan(&hits).Error
	if err != nil {
		return nil, err
	}
	return hits, nil
}

// vectorLiteral 把一条向量按 float32 的最短可还原格式拼成 PG 的文本形式：
// '[0.1,0.2]'::vector。不引入新的 Go 依赖（strconv 就够）。
func vectorLiteral(v []float32) (string, error) {
	if len(v) == 0 {
		return "", errors.New("空向量")
	}
	var b strings.Builder
	b.WriteByte('[')
	for i, f := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String(), nil
}

// ── 内核侧的空间读口与删向量 ─────────────────────────────────────────────────

// listSpaces 列登记表里的全部空间（删向量时遍历它；启动自愈也用它）。
func (s *Service) listSpaces(ctx context.Context) ([]SpaceInfo, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	return newSpaceRegistry(s.db, s.cfg.Schema).List(ctx)
}

// EnsureKnownSpaces 对登记表里的每个空间各调一次 EnsureSpace——**自愈**：
// 库被恢复、表被误删时把空间表与 HNSW 索引补回来。
// 已经存在且维度一致 → 原样返回；维度不一致 → 报错（不覆盖）。
func (s *Service) EnsureKnownSpaces(ctx context.Context) error {
	if s == nil || s.deps.Index == nil {
		return nil
	}
	spaces, err := s.listSpaces(ctx)
	if err != nil {
		return err
	}
	for _, sp := range spaces {
		if _, err := s.deps.Index.EnsureSpace(ctx, SpaceSpec{
			SpaceID: sp.SpaceID, Ref: sp.Ref, BaseURL: sp.BaseURL, Dim: sp.Dim,
		}); err != nil {
			log.Printf("memory vector: 空间 %s 自愈失败：%v", sp.SpaceID, err)
		}
	}
	return nil
}

// deleteVectorsForItem 把这条记忆的向量从**每个**空间表里删掉。
//
// 「离开 active 时删向量」：superseded / removed / archived 都不复活——向量留着没人读，
// 表只增不减（施工包 M6 §「离开 active 时删向量」）。空间数有上限（默认 64），
// 这个循环是有限的。
//
// db 是**调用方的事务句柄**——删除与状态迁移在同一笔事务里。
func (s *Service) deleteVectorsForItem(ctx context.Context, db *gorm.DB, itemID string) {
	if s == nil || s.deps.Index == nil || itemID == "" {
		return
	}
	if db == nil {
		db = s.db
	}
	spaces, err := s.listSpaces(ctx)
	if err != nil {
		log.Printf("memory vector: 读空间登记表失败（删向量 %s）：%v", itemID, err)
		return
	}
	for _, sp := range spaces {
		if err := s.deps.Index.Delete(ctx, sp.SpaceID, []string{itemID}); err != nil {
			log.Printf("memory vector: 删向量失败（空间 %s 记忆 %s）：%v", sp.SpaceID, itemID, err)
		}
	}
}
