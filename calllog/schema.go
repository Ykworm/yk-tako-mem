// 本文件：这张表的 schema 前缀那一套（与 memory / modelconfig 同一个形状，各自一份）。
//
// 为什么各自一份而不是共用一个 util：子仓的包之间不许互相依赖成一个 common（施工包 §13）。
// 这一份只做两件事：
//   - 建表与索引时给表名加前缀（第一包默认 public；第二包搬进 tm 时只改这一处）；
//   - 运行时读写用同一份前缀，不写死 public。
package calllog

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

// schemaNameRe 是 schema 前缀的形状：字母或下划线开头，小写字母数字与下划线，最长 63。
var schemaNameRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// NormalizeSchema 把空前缀收成 public，并拒绝不是合法标识符的名字。
func NormalizeSchema(s string) (string, error) {
	if s == "" {
		return "public", nil
	}
	if !schemaNameRe.MatchString(s) {
		return "", fmt.Errorf("calllog schema %q 不合法", s)
	}
	return s, nil
}

// schemaNamer 只被本包的 TableName 读。其它表仍走嵌入的默认命名。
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

// TableName 把表名放进 schema 前缀里。
func (Record) TableName(n schema.Namer) string { return tableInSchema(n, "model_call_logs") }

// bindSchema 给这份连接单独的命名策略、schema 缓存和 SQL 改写，不改调用方原来的 *gorm.DB。
// SQLite 用空 schema（裸表名）。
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

// qualPool 改写经过这份连接的 SQL：裸表名加 schema。已经带点或引号的不再加一遍。
type qualPool struct {
	inner  gorm.ConnPool
	schema string
}

func (p qualPool) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return p.inner.PrepareContext(ctx, qualifySchemaSQL(query, p.schema))
}

func (p qualPool) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	return p.inner.ExecContext(ctx, qualifySchemaSQL(query, p.schema), args...)
}

func (p qualPool) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return p.inner.QueryContext(ctx, qualifySchemaSQL(query, p.schema), args...)
}

func (p qualPool) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	return p.inner.QueryRowContext(ctx, qualifySchemaSQL(query, p.schema), args...)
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

// schemaTableRe 认这张表的裸表名。
var schemaTableRe = regexp.MustCompile(`(^|[^A-Za-z0-9_."])(model_call_logs)([^A-Za-z0-9_]|$)`)

// qualifySchemaSQL 给裸表名加 schema。已经带点或引号的不再加，避免 public.public.x。
func qualifySchemaSQL(sql, schemaName string) string {
	if schemaName == "" || sql == "" {
		return sql
	}
	return schemaTableRe.ReplaceAllString(sql, "${1}"+schemaName+".${2}${3}")
}
