// 本文件：这张表的写入与清理。
//
// 写入是**尽力而为**：Write 自己不吞错误（调用方要知道自己写没写成），
// 但**调用方**（宿主那三个写入点）不许因为它失败而影响业务——
// 落库口那一层负责把错误变成一条日志。
package calllog

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/oklog/ulid/v2"
	"gorm.io/gorm"
)

// IDPrefix 是这一行的主键前缀。后面跟一个 ULID（26 位大写 Crockford）。
const IDPrefix = "mcl_"

// RetentionDays 是保留天数：180 天。清理循环每天跑一次，删掉比它更早的行。
const RetentionDays = 180

// Store 是这张表的一个门面：一份连接 + 一个 schema 前缀。
//
// 迁移（ Migrate ）与运行时读写用**同一个前缀**——第一包默认 public，
// 第二包搬进 tm 时只改这一处。
type Store struct {
	db     *gorm.DB
	schema string
}

// New 造一个门面。schemaName 空 = public（PG）；SQLite 传空串 = 裸表名。
func New(db *gorm.DB, schemaName string) *Store {
	if db == nil {
		return nil
	}
	name := schemaName
	if db.Dialector != nil && db.Dialector.Name() == "sqlite" {
		name = ""
	} else {
		n, err := NormalizeSchema(schemaName)
		if err != nil {
			// 名字不合法时不猜：留空 = 不带前缀，宁可裸表名也不写到错的 schema 里。
			n = ""
		}
		name = n
	}
	return &Store{db: bindSchema(db, name), schema: name}
}

// Schema 返回这个门面用的 schema 前缀（SQLite 是空串）。
func (s *Store) Schema() string {
	if s == nil {
		return ""
	}
	return s.schema
}

// DB 返回底层连接（只读用途）。
func (s *Store) DB() *gorm.DB {
	if s == nil {
		return nil
	}
	return s.db
}

// Migrate 建 model_call_logs 与它的两个索引。
//
// 由 app 在启动锁之后按原顺序调（与 memory / modelconfig 同一套位置）；
// 各包不在 init 里迁。schemaName 空 = 不带前缀（SQLite durable）。
//
// 两个索引按施工包第 8 节：控制台最常查的两条路——
// 「这个租户这个人最近调了什么」与「这个租户最近调了什么」。
func Migrate(db *gorm.DB, schemaName string) error {
	if db == nil {
		return nil
	}
	name := schemaName
	if db.Dialector != nil && db.Dialector.Name() == "sqlite" {
		name = ""
	} else {
		n, err := NormalizeSchema(schemaName)
		if err != nil {
			return err
		}
		name = n
		if err := db.Exec("CREATE SCHEMA IF NOT EXISTS " + name).Error; err != nil {
			return err
		}
	}
	tx := bindSchema(db, name)
	if err := tx.AutoMigrate(&Record{}); err != nil {
		return err
	}
	for _, idx := range []struct{ name, cols string }{
		{"model_call_logs_tenant_user", "tenant_id, user_id, created_at"},
		{"model_call_logs_tenant", "tenant_id, created_at"},
	} {
		// 索引名**不带 schema 前缀**——PG 的 CREATE INDEX 不认带 schema 的索引名
		// （索引落在表所在的 schema 里；带前缀会报 syntax error at or near "."）。
		stmt := "CREATE INDEX IF NOT EXISTS " + idx.name + " ON " +
			tableInSchema(tx.Config.NamingStrategy, "model_call_logs") + " (" + idx.cols + ")"
		if err := tx.Exec(stmt).Error; err != nil {
			return err
		}
	}
	return nil
}

// NewID 造这一行的主键：mcl_<ULID>。
//
// ULID 的大写 Crockford 编码与拼接方式**对齐内核现有的行 id**（memoryRowID / newRowID），
// 不另发明一种。
func NewID() (string, error) {
	id, err := ulid.New(ulid.Now(), rand.Reader)
	if err != nil {
		return "", err
	}
	return IDPrefix + id.String(), nil
}

// Write 写一行。
//
// 调用方负责「写失败不影响业务」：这一层把错误原样返回，
// 落库口那层把它变成一条日志，不往上抛。
func (s *Store) Write(ctx context.Context, rec Record) error {
	if s == nil || s.db == nil {
		return errors.New("模型调用日志没有装配")
	}
	if rec.ID == "" {
		id, err := NewID()
		if err != nil {
			return err
		}
		rec.ID = id
	}
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now().UTC()
	}
	if rec.TotalTokens == 0 {
		rec.TotalTokens = rec.PromptTokens + rec.CompletionTokens
	}
	return s.db.WithContext(ctx).Create(&rec).Error
}

// PurgeBefore 删掉 created_at 早于 cutoff 的行，返回删掉了几行。
//
// 保留 180 天的清理循环调它（每天一次）。cutoff 是零值时**不删**——
// 「没有截止时间」不是「全删」。
func (s *Store) PurgeBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("模型调用日志没有装配")
	}
	if cutoff.IsZero() {
		return 0, nil
	}
	res := s.db.WithContext(ctx).
		Where("created_at < ?", cutoff.UTC()).
		Delete(&Record{})
	return res.RowsAffected, res.Error
}

// PurgeBefore 是包一层的便捷函数（不造门面）。
func PurgeBefore(ctx context.Context, db *gorm.DB, schemaName string, cutoff time.Time) (int64, error) {
	return New(db, schemaName).PurgeBefore(ctx, cutoff)
}
