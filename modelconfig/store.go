// 本文件：用户级那张表（model_slot_settings）的 gorm 模型与迁移。
//
// 组织级那两格**不在这里**：组织配置是 tenant_settings 的 JSON 列（runtimeConfig），
// 由宿主存，宿主实现 OrgSource 端口给它读。
package modelconfig

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"regexp"
	"sync"
	"time"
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
		return "", fmt.Errorf("modelconfig schema %q 不合法", s)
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

// ModelSlotSetting 是用户级一格的落库形状。主键是「租户 + 用户 + 格」。
//
// APIKeySealed 是封存后的密钥（seal2:…）；没有密钥的格留空。
// KeyFP 是密钥指纹的明文短串，读接口靠它回显——**明文密钥永远不落这一列以外的任何地方**。
type ModelSlotSetting struct {
	TenantID     string    `gorm:"column:tenant_id;primaryKey;type:text"`
	UserID       string    `gorm:"column:user_id;primaryKey;type:text"`
	Slot         string    `gorm:"column:slot;primaryKey;type:text"`
	Ref          string    `gorm:"column:ref;type:text"`
	BaseURL      string    `gorm:"column:base_url;type:text"`
	Protocol     string    `gorm:"column:protocol;type:text"`
	APIKeySealed string    `gorm:"column:api_key_sealed;type:text"`
	KeyFP        string    `gorm:"column:key_fp;type:text"`
	UpdatedBy    string    `gorm:"column:updated_by;type:text"`
	Version      int64     `gorm:"column:version"`
	CreatedAt    time.Time `gorm:"column:created_at"`
	UpdatedAt    time.Time `gorm:"column:updated_at"`
}

// TableName 把表名放进 schema 前缀里。
func (ModelSlotSetting) TableName(n schema.Namer) string {
	return tableInSchema(n, "model_slot_settings")
}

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
		BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error)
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
		return qualTx{qualPool: qualPool{inner: tx, schema: schemaName}, committer: c}
	}
	return qualPool{inner: tx, schema: schemaName}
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
var schemaTableRe = regexp.MustCompile(`(^|[^A-Za-z0-9_."])(model_slot_settings)([^A-Za-z0-9_]|$)`)

// qualifySchemaSQL 给裸表名加 schema。已经带点或引号的不再加，避免 public.public.x。
func qualifySchemaSQL(sql, schemaName string) string {
	if schemaName == "" || sql == "" {
		return sql
	}
	return schemaTableRe.ReplaceAllString(sql, "${1}"+schemaName+".${2}${3}")
}

// Migrate 建 model_slot_settings。schemaName 空 = 不带前缀（SQLite durable）。
//
// 由 app 在启动锁之后按原顺序调；各包不在 init 里迁。
func Migrate(db *gorm.DB, schemaName string) error {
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
	return bindSchema(db, schemaName).AutoMigrate(&ModelSlotSetting{})
}
