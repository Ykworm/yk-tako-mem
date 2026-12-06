package calllog

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// 一次性库：前缀 tako_calllog_，与记忆内核的 tako_mem_ 分开，两个包并行时不会互相删库。
const testPGAdminDSN = "host=127.0.0.1 port=5433 dbname=postgres sslmode=disable"

func testPGDSN(db string) string {
	return fmt.Sprintf("host=127.0.0.1 port=5433 dbname=%s sslmode=disable", db)
}

// newTestStore 起一个一次性库，把表与索引建好，返回门面与**没绑 schema 的**那条连接
// （查 pg_tables / pg_indexes 这类系统表要用它：门面的连接会把表名当裸名改写）。
func newTestStore(t *testing.T) (*Store, *gorm.DB) {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("tako_calllog_%d_%s", time.Now().UnixNano(), hex.EncodeToString(b[:]))
	admin, err := gorm.Open(postgres.Open(testPGAdminDSN), &gorm.Config{})
	if err != nil {
		t.Fatalf("连 5433 失败: %v", err)
	}
	if err := admin.Exec("CREATE DATABASE " + name).Error; err != nil {
		t.Fatalf("建库 %s 失败: %v", name, err)
	}
	t.Cleanup(func() {
		if err := admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)").Error; err != nil {
			t.Logf("DROP DATABASE %s: %v", name, err)
		}
		if sqlDB, err := admin.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	db, err := gorm.Open(postgres.Open(testPGDSN(name)), &gorm.Config{})
	if err != nil {
		t.Fatalf("连 %s 失败: %v", name, err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	if err := Migrate(db, "public"); err != nil {
		t.Fatalf("迁移失败: %v", err)
	}
	return New(db, "public"), db
}

func TestMigrateCreatesTableAndIndexes(t *testing.T) {
	_, raw := newTestStore(t)
	var n int64
	if err := raw.Raw(`SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = 'model_call_logs'`).Scan(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("public.model_call_logs = %d 张表, want 1", n)
	}
	for _, idx := range []string{"model_call_logs_tenant_user", "model_call_logs_tenant"} {
		var c int64
		if err := raw.Raw(`SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND indexname = ?`, idx).Scan(&c).Error; err != nil {
			t.Fatal(err)
		}
		if c != 1 {
			t.Fatalf("索引 %s = %d 个, want 1", idx, c)
		}
	}
	// 迁移可重入（app 每次启动都调）。
	if err := Migrate(raw, "public"); err != nil {
		t.Fatalf("第二次迁移失败: %v", err)
	}
}

func TestWriteAndReadBack(t *testing.T) {
	st, _ := newTestStore(t)
	ctx := context.Background()
	rec := Record{
		TenantID:         "t1",
		UserID:           "u1",
		Purpose:          PurposeAgent,
		Origin:           OriginRun,
		Ref:              "deepseek/deepseek-chat",
		KeyFP:            "aabbccddeeff",
		Level:            LevelUser,
		RunID:            "r1",
		JobID:            "",
		PromptTokens:     120,
		CompletionTokens: 30,
		DurationMS:       842,
		OK:               true,
		ErrCode:          "",
		CreatedAt:        time.Now().UTC().Truncate(time.Millisecond),
	}
	if err := st.Write(ctx, rec); err != nil {
		t.Fatal(err)
	}
	var got []Record
	if err := st.DB().WithContext(ctx).Order("created_at").Find(&got).Error; err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("写了 %d 行, want 1", len(got))
	}
	g := got[0]
	if !strings.HasPrefix(g.ID, IDPrefix) {
		t.Fatalf("主键 = %q, want %s 前缀", g.ID, IDPrefix)
	}
	if g.TenantID != "t1" || g.UserID != "u1" || g.Purpose != PurposeAgent || g.Origin != OriginRun {
		t.Fatalf("身份那几列 = %+v", g)
	}
	if g.Ref != rec.Ref || g.KeyFP != rec.KeyFP || g.Level != LevelUser {
		t.Fatalf("模型那几列 = %+v", g)
	}
	if g.RunID != "r1" || g.JobID != "" {
		t.Fatalf("run/job = %q/%q", g.RunID, g.JobID)
	}
	if g.PromptTokens != 120 || g.CompletionTokens != 30 || g.TotalTokens != 150 {
		t.Fatalf("token = %d/%d/%d, want 120/30/150", g.PromptTokens, g.CompletionTokens, g.TotalTokens)
	}
	if g.DurationMS != 842 || !g.OK || g.ErrCode != "" {
		t.Fatalf("耗时与成败 = %d %v %q", g.DurationMS, g.OK, g.ErrCode)
	}
	if g.CreatedAt.IsZero() {
		t.Fatal("created_at 是零值")
	}
}

func TestPurgeBeforeDeletesOldRowsOnly(t *testing.T) {
	st, _ := newTestStore(t)
	ctx := context.Background()
	cutoff := time.Now().UTC().Truncate(time.Second)
	old := Record{TenantID: "t1", Purpose: PurposeAgent, Origin: OriginRun, Ref: "d/m", Level: LevelOrg,
		CreatedAt: cutoff.Add(-48 * time.Hour)}
	mid := Record{TenantID: "t1", Purpose: PurposeAgent, Origin: OriginRun, Ref: "d/m", Level: LevelOrg,
		CreatedAt: cutoff.Add(-time.Hour)}
	fresh := Record{TenantID: "t1", Purpose: PurposeAgent, Origin: OriginRun, Ref: "d/m", Level: LevelOrg,
		CreatedAt: cutoff.Add(time.Hour)}
	for _, r := range []Record{old, mid, fresh} {
		if err := st.Write(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	var before int64
	if err := st.DB().WithContext(ctx).Model(&Record{}).Count(&before).Error; err != nil {
		t.Fatal(err)
	}
	if before != 3 {
		t.Fatalf("清理前 %d 行, want 3", before)
	}
	deleted, err := st.PurgeBefore(ctx, cutoff.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("删了 %d 行, want 1", deleted)
	}
	var after int64
	if err := st.DB().WithContext(ctx).Model(&Record{}).Count(&after).Error; err != nil {
		t.Fatal(err)
	}
	if after != 2 {
		t.Fatalf("清理后 %d 行, want 2", after)
	}
	// 零值截止时间 = 不删。
	if n, err := st.PurgeBefore(ctx, time.Time{}); err != nil || n != 0 {
		t.Fatalf("零值截止时间删了 %d 行 err=%v, want 0 行", n, err)
	}
	// 包一层的 PurgeBefore 也是同一件事（施工包 §6 M7 点名的那个入口）。
	pkgDeleted, err := PurgeBefore(ctx, st.DB(), "public", cutoff.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if pkgDeleted != 0 {
		t.Fatalf("包一层清掉 %d 行, want 0（剩下的都是 cutoff 之后的）", pkgDeleted)
	}
}

func TestSummariesGroupByTenantUserLevel(t *testing.T) {
	st, _ := newTestStore(t)
	ctx := context.Background()
	rows := []Record{
		{TenantID: "t1", UserID: "u1", Purpose: PurposeAgent, Origin: OriginRun, Ref: "d/m", Level: LevelUser,
			PromptTokens: 10, CompletionTokens: 5, DurationMS: 100, OK: true},
		{TenantID: "t1", UserID: "u1", Purpose: PurposeAgent, Origin: OriginRun, Ref: "d/m", Level: LevelUser,
			PromptTokens: 20, CompletionTokens: 10, DurationMS: 200, OK: false, ErrCode: "http_500"},
		{TenantID: "t1", UserID: "u2", Purpose: PurposeEmbedding, Origin: OriginMemoryJob, Ref: "e/m", Level: LevelOrg,
			PromptTokens: 7, CompletionTokens: 0, DurationMS: 50, OK: true},
		{TenantID: "t2", UserID: "u9", Purpose: PurposeAgent, Origin: OriginRun, Ref: "d/m", Level: LevelInstance,
			PromptTokens: 999, CompletionTokens: 0, DurationMS: 999, OK: true},
	}
	for _, r := range rows {
		if err := st.Write(ctx, r); err != nil {
			t.Fatal(err)
		}
	}

	byTenant, err := st.SummaryByTenant(ctx, "t1", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(byTenant) != 2 {
		t.Fatalf("按租户分组 = %d 组, want 2（agent/user 与 embedding/org）", len(byTenant))
	}
	total := int64(0)
	for _, s := range byTenant {
		total += s.Calls
	}
	if total != 3 {
		t.Fatalf("t1 的调用数 = %d, want 3", total)
	}

	byUser, err := st.SummaryByUser(ctx, "t1", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(byUser) != 2 {
		t.Fatalf("按用户分组 = %d 组, want 2", len(byUser))
	}
	for _, s := range byUser {
		switch s.UserID {
		case "u1":
			if s.Calls != 2 || s.Failures != 1 || s.PromptTokens != 30 || s.CompletionTokens != 15 || s.TotalTokens != 45 {
				t.Fatalf("u1 = %+v", s)
			}
			if s.DurationMS != 300 {
				t.Fatalf("u1 耗时合计 = %d, want 300", s.DurationMS)
			}
		case "u2":
			if s.Calls != 1 || s.Failures != 0 {
				t.Fatalf("u2 = %+v", s)
			}
		default:
			t.Fatalf("多出来的用户 = %q", s.UserID)
		}
	}

	byLevel, err := st.SummaryByLevel(ctx, "t1", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(byLevel) != 2 {
		t.Fatalf("按级别分组 = %d 组, want 2", len(byLevel))
	}
	levels := map[string]int64{}
	for _, s := range byLevel {
		levels[s.Level] = s.Calls
	}
	if levels[LevelUser] != 2 || levels[LevelOrg] != 1 {
		t.Fatalf("按级别 = %+v", levels)
	}

	// 别的租户的行不许出现在这个租户的汇总里。
	for _, s := range byUser {
		if s.UserID == "u9" {
			t.Fatal("t2 的用户混进了 t1 的汇总")
		}
	}
}

func TestSanitizeErrCodeMasksSecretAndTruncates(t *testing.T) {
	key := "sk-live-abcdef0123456789"
	raw := "invalid api key: " + key + " (retry later)"
	got := SanitizeErrCode(raw, key)
	if strings.Contains(got, key) {
		t.Fatalf("洗完还有密钥明文：%q", got)
	}
	if !strings.Contains(got, MaskedSecret) {
		t.Fatalf("洗完没有打码：%q", got)
	}
	// 长度上限 200 个字符。
	long := strings.Repeat("x", 500)
	cut := SanitizeErrCode(long, key)
	if n := len([]rune(cut)); n != MaxErrCodeLen {
		t.Fatalf("截断后 %d 个字符, want %d", n, MaxErrCodeLen)
	}
	// 截断把密钥前半段留在末尾时也要洗掉。
	truncKey := "sk-live-abcdef0123456789"
	half := truncKey[:10]
	got2 := SanitizeErrCode(strings.Repeat("y", 195)+half+" tail", truncKey)
	if strings.Contains(got2, half) {
		t.Fatalf("截断后仍留着密钥前半段：%q", got2)
	}
	// 没有密钥时原样返回（只截断）。
	if got3 := SanitizeErrCode("http_401", ""); got3 != "http_401" {
		t.Fatalf("无密钥时 = %q, want http_401", got3)
	}
}
