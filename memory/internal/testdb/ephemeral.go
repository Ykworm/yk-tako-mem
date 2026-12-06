// Package testdb 管记忆内核测试用的一次性 PostgreSQL 库。
//
// 前缀是 tako_mem_，和 runengine 的 tako_test_ 分开，两个包并行时不会互相删库。
// 只接受 tako_mem_<unixnano>_<hex>；绝不 DROP 真实库或其它前缀。
package testdb

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	// Prefix 是临时库名前缀；清扫用 LIKE 'tako_mem_%'。
	Prefix = "tako_mem_"
	// DefaultMaxAge：超过此时长的残留库才由 SweepStale 删除（避开并行测试互杀）。
	DefaultMaxAge = time.Hour
)

// nameRe 只放行本包 NewName 产出的形态；其它名字一律拒删。
var nameRe = regexp.MustCompile(`^tako_mem_[0-9]+_[0-9a-f]+$`)

// NewName 生成 tako_mem_<unixnano>_<8hex>。
func NewName() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s%d_%s", Prefix, time.Now().UnixNano(), hex.EncodeToString(b[:])), nil
}

// ValidName 报告名字是否允许被 DROP（安全硬规则）。
func ValidName(name string) bool {
	return nameRe.MatchString(name)
}

// CreatedAt 从库名解析创建时间；解析失败返回 false（清扫跳过，不误删）。
func CreatedAt(name string) (time.Time, bool) {
	if !ValidName(name) {
		return time.Time{}, false
	}
	rest := strings.TrimPrefix(name, Prefix)
	i := strings.IndexByte(rest, '_')
	if i <= 0 {
		return time.Time{}, false
	}
	nano, err := strconv.ParseInt(rest[:i], 10, 64)
	if err != nil || nano <= 0 {
		return time.Time{}, false
	}
	return time.Unix(0, nano), true
}

// RegisterDrop 在建库成功后立刻调用：挂 t.Cleanup，用 WITH (FORCE) 删库；
// 失败 t.Logf，不静默忽略。顺带关闭 admin 底层连接。
func RegisterDrop(t *testing.T, admin *gorm.DB, name string) {
	t.Helper()
	if !ValidName(name) {
		t.Fatalf("testdb: refuse DROP for unsafe name %q", name)
	}
	t.Cleanup(func() {
		sql := "DROP DATABASE IF EXISTS " + name + " WITH (FORCE)"
		if err := admin.Exec(sql).Error; err != nil {
			t.Logf("DROP DATABASE %s: %v", name, err)
		}
		if sqlDB, err := admin.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
}

// SweepStale 列出 adminDSN 上的 tako_mem_%，对可解析且年龄超过 maxAge 的执行
// DROP … WITH (FORCE)。连不上或列表失败只写日志，不返回 error 拦 TestMain。
func SweepStale(adminDSN string, maxAge time.Duration) {
	SweepStaleTo(log.Writer(), adminDSN, maxAge)
}

// SweepStaleTo 同 SweepStale，日志写到 w（单测可注入）。
func SweepStaleTo(w io.Writer, adminDSN string, maxAge time.Duration) {
	if maxAge <= 0 {
		maxAge = DefaultMaxAge
	}
	if w == nil {
		w = io.Discard
	}
	admin, err := gorm.Open(postgres.Open(adminDSN), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		fmt.Fprintf(w, "testdb.SweepStale: connect admin: %v\n", err)
		return
	}
	defer func() {
		if sqlDB, err := admin.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}()

	var names []string
	if err := admin.Raw(`SELECT datname FROM pg_database WHERE datname LIKE ?`, Prefix+"%").
		Scan(&names).Error; err != nil {
		fmt.Fprintf(w, "testdb.SweepStale: list: %v\n", err)
		return
	}
	cutoff := time.Now().Add(-maxAge)
	for _, name := range names {
		created, ok := CreatedAt(name)
		if !ok {
			continue
		}
		if created.After(cutoff) {
			continue
		}
		sql := "DROP DATABASE IF EXISTS " + name + " WITH (FORCE)"
		if err := admin.Exec(sql).Error; err != nil {
			fmt.Fprintf(w, "testdb.SweepStale: DROP %s: %v\n", name, err)
			continue
		}
		fmt.Fprintf(w, "testdb.SweepStale: dropped %s (created %s)\n", name, created.UTC().Format(time.RFC3339Nano))
	}
}
