package memory

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"regexp"
	"sync"
	"unsafe"

	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

var schemaNameRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// NormalizeSchema 把空前缀收成 public，并拒绝不是合法标识符的名字。
func NormalizeSchema(s string) (string, error) {
	if s == "" {
		return "public", nil
	}
	if !schemaNameRe.MatchString(s) {
		return "", fmt.Errorf("memory schema %q 不合法", s)
	}
	return s, nil
}

// schemaNamer 只被记忆模型的 TableName 读。其它表仍走嵌入的默认命名。
type schemaNamer struct {
	schema.NamingStrategy
	schema string
}

func tableInSchema(n schema.Namer, table string) string {
	if sn, ok := n.(schemaNamer); ok {
		if sn.schema == "" {
			return table
		}
		return sn.schema + "." + table
	}
	return "public." + table
}

func (MemoryItem) TableName(n schema.Namer) string { return tableInSchema(n, "memory_items") }
func (MemoryJob) TableName(n schema.Namer) string  { return tableInSchema(n, "memory_jobs") }

// bindSchema 给这份连接单独的命名策略、schema 缓存和 SQL 改写，不改调用方原来的 *gorm.DB。
// SQLite 用空 schema（裸表名）。外部事务不经过这里，调用方要自己用 tbl / qualifyMemorySQL。
func bindSchema(db *gorm.DB, schemaName string) *gorm.DB {
	if db == nil {
		return nil
	}
	ctx := context.Background()
	if db.Statement != nil && db.Statement.Context != nil {
		ctx = db.Statement.Context
	}
	tx := db.Session(&gorm.Session{NewDB: true, Context: ctx})
	tx.Config.NamingStrategy = schemaNamer{NamingStrategy: schema.NamingStrategy{}, schema: schemaName}
	rv := reflect.ValueOf(tx.Config).Elem().FieldByName("cacheStore")
	fresh := &sync.Map{}
	reflect.NewAt(rv.Type(), unsafe.Pointer(rv.UnsafeAddr())).Elem().Set(reflect.ValueOf(fresh))
	if schemaName != "" && tx.Statement != nil && tx.Statement.ConnPool != nil {
		tx.Statement.ConnPool = &qualPool{inner: tx.Statement.ConnPool, schema: schemaName}
	}
	return tx
}

// tbl 拼出带 schema 的表名。schema 空（SQLite）时返回裸名。宿主的 runlog 表不走这里。
func (s *Service) tbl(name string) string {
	if s == nil || s.cfg.Schema == "" {
		return name
	}
	return s.cfg.Schema + "." + name
}

// schemaOf 在 New / Configure 里决定前缀：SQLite 不用 schema，其它库空值收成 public。
func schemaOf(db *gorm.DB, requested string) (string, error) {
	if db != nil && db.Dialector != nil && db.Dialector.Name() == "sqlite" {
		return "", nil
	}
	return NormalizeSchema(requested)
}

var memTableRe = regexp.MustCompile(`(^|[^A-Za-z0-9_."])(memory_items|memory_jobs|resident_notes|recall_items)([^A-Za-z0-9_]|$)`)

// qualifyMemorySQL 给裸表名加 schema。已经带点或引号的不再加，避免 public.public.memory_items。
func qualifyMemorySQL(sql, schemaName string) string {
	if schemaName == "" || sql == "" {
		return sql
	}
	return memTableRe.ReplaceAllString(sql, "${1}"+schemaName+".${2}${3}")
}

func (s *Service) q(sql string) string {
	if s == nil {
		return sql
	}
	return qualifyMemorySQL(sql, s.cfg.Schema)
}

// qualPool 改写经过这份连接的 SQL。GORM 已经写成 schema.table 的语句因为前面有点或引号，不会再加一遍。
type qualPool struct {
	inner  gorm.ConnPool
	schema string
}

func (p qualPool) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return p.inner.PrepareContext(ctx, qualifyMemorySQL(query, p.schema))
}

func (p qualPool) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	return p.inner.ExecContext(ctx, qualifyMemorySQL(query, p.schema), args...)
}

func (p qualPool) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return p.inner.QueryContext(ctx, qualifyMemorySQL(query, p.schema), args...)
}

func (p qualPool) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	return p.inner.QueryRowContext(ctx, qualifyMemorySQL(query, p.schema), args...)
}

func (p qualPool) BeginTx(ctx context.Context, opt *sql.TxOptions) (gorm.ConnPool, error) {
	if b, ok := p.inner.(interface {
		BeginTx(context.Context, *sql.TxOptions) (gorm.ConnPool, error)
	}); ok {
		tx, err := b.BeginTx(ctx, opt)
		if err != nil {
			return nil, err
		}
		return wrapQualTx(tx, p.schema), nil
	}
	if b, ok := p.inner.(interface {
		BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
	}); ok {
		tx, err := b.BeginTx(ctx, opt)
		if err != nil {
			return nil, err
		}
		return &qualTx{qualPool: qualPool{inner: tx, schema: p.schema}, committer: tx}, nil
	}
	return nil, gorm.ErrInvalidTransaction
}

func wrapQualTx(tx gorm.ConnPool, schemaName string) gorm.ConnPool {
	if c, ok := tx.(interface {
		Commit() error
		Rollback() error
	}); ok {
		return &qualTx{qualPool: qualPool{inner: tx, schema: schemaName}, committer: c}
	}
	return &qualPool{inner: tx, schema: schemaName}
}

type qualTx struct {
	qualPool
	committer interface {
		Commit() error
		Rollback() error
	}
}

func (t qualTx) Commit() error   { return t.committer.Commit() }
func (t qualTx) Rollback() error { return t.committer.Rollback() }

// MigrateModels 建 memory_items / memory_jobs。schemaName 空 = 不带前缀（SQLite durable）。
func MigrateModels(db *gorm.DB, schemaName string) error {
	if db == nil {
		return nil
	}
	if schemaName != "" {
		name, err := NormalizeSchema(schemaName)
		if err != nil {
			return err
		}
		schemaName = name
		if err := db.Exec("CREATE SCHEMA IF NOT EXISTS " + schemaName).Error; err != nil {
			return err
		}
	}
	return bindSchema(db, schemaName).AutoMigrate(&MemoryItem{}, &MemoryJob{})
}
