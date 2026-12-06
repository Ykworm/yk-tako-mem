package memory

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ykworm/yk-tako-mem/memory/internal/testdb"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// Store 是测试里对内核的称呼。方法都在 *Service 上。
type Store = Service

const (
	testLease = 30 * time.Second
	testTTL   = 300 * time.Second
)

var testOwner = principal{TenantID: "default", UserID: "u_test", Role: "owner"}

const testPGAdminDSN = "host=127.0.0.1 port=5433 dbname=postgres sslmode=disable"

func testPGDSN(db string) string {
	return fmt.Sprintf("host=127.0.0.1 port=5433 dbname=%s sslmode=disable", db)
}

type principal struct {
	TenantID string
	UserID   string
	Role     string
}

type dataScope struct {
	TenantID string
	UserID   string
	Scope    string
}

type WorkspaceRef struct {
	TenantID    string
	SessionID   SessionID
	Root        string
	TenantRoot  string
	WorkspaceID string
}

type harnessKey int

const (
	keyPrincipal harnessKey = iota
	keyScope
	keyWorkspace
	keyNote
	keyLocker
)

type harnessNote struct {
	run     RunID
	session SessionID
	userSeq int64
}

func withPrincipal(ctx context.Context, p principal) context.Context {
	return context.WithValue(ctx, keyPrincipal, p)
}

func withScope(ctx context.Context, sc dataScope) context.Context {
	if sc.Scope == "" {
		sc.Scope = "user"
	}
	return context.WithValue(ctx, keyScope, sc)
}

func withWorkspace(ctx context.Context, ref WorkspaceRef) context.Context {
	return context.WithValue(ctx, keyWorkspace, ref)
}

func newNoteBox(session SessionID, run RunID, userSeq int64) *harnessNote {
	return &harnessNote{session: session, run: run, userSeq: userSeq}
}

func withNoteBox(ctx context.Context, box *harnessNote) context.Context {
	return context.WithValue(ctx, keyNote, box)
}

// FileLocker 是测试塞进 ctx 的写锁。内核的文件面先看它。
type FileLocker interface {
	Lock(ctx context.Context, keys []string) (func(), error)
}

func WithFileLocker(ctx context.Context, locker FileLocker) context.Context {
	return context.WithValue(ctx, keyLocker, locker)
}

func testDeps() Deps {
	return Deps{
		Identity: testIdentity,
		Runlog:   harnessRunlog{},
		Files:    harnessFiles{},
		Now:      func() time.Time { return time.Now().UTC() },
		Run: func(ctx context.Context) (RunBox, bool) {
			box, ok := ctx.Value(keyNote).(*harnessNote)
			if !ok || box == nil {
				return RunBox{}, false
			}
			return RunBox{RunID: box.run, SessionID: box.session, UserSeq: box.userSeq}, true
		},
	}
}

func testIdentity(ctx context.Context) (Viewer, bool) {
	var v Viewer
	if p, ok := ctx.Value(keyPrincipal).(principal); ok {
		v.HasPrincipal = true
		v.TenantID = p.TenantID
		v.UserID = p.UserID
	}
	if sc, ok := ctx.Value(keyScope).(dataScope); ok {
		v.Scope = sc.Scope
		v.ScopeTenant = sc.TenantID
		v.ScopeUser = sc.UserID
		v.ScopeActive = sc.TenantID != "" || sc.UserID != ""
	}
	if ref, ok := ctx.Value(keyWorkspace).(WorkspaceRef); ok {
		v.WorkspacePresent = true
		v.WorkspaceID = ref.WorkspaceID
		v.WorkspaceTenant = ref.TenantID
		v.WorkspaceRootOK = ref.Root != ""
	}
	return v, true
}

type harnessRunlog struct{}

func (harnessRunlog) EvidenceColumnSQL() string {
	return `(SELECT e.created_at FROM runlog_entries e WHERE e.run_id = m.source_run_id AND e.seq = m.source_seq ORDER BY e.created_at LIMIT 1)`
}

func (harnessRunlog) EvidenceTime(ctx context.Context, db *gorm.DB, runID RunID, seq int64) (time.Time, bool, error) {
	if runID == "" || seq <= 0 || db == nil {
		return time.Time{}, false, nil
	}
	var t time.Time
	err := db.WithContext(ctx).Raw(
		`SELECT created_at FROM runlog_entries WHERE run_id = ? AND seq = ? ORDER BY created_at LIMIT 1`,
		runID, seq).Scan(&t).Error
	if err != nil || t.IsZero() {
		return time.Time{}, false, err
	}
	return t, true, nil
}

func (harnessRunlog) Window(ctx context.Context, db *gorm.DB, anchor RunlogAnchor, n int) ([]RunlogLine, error) {
	return nil, nil
}

func (harnessRunlog) Trajectory(ctx context.Context, db *gorm.DB, runID RunID) ([]RunlogLine, error) {
	return nil, nil
}

type harnessFiles struct{}

func (harnessFiles) UserDir(ctx context.Context, root, tenantID, userID string) (string, error) {
	if root == "" || tenantID == "" || userID == "" || strings.Contains(userID, "/") || userID == "." || userID == ".." {
		return "", os.ErrInvalid
	}
	return filepath.Join(root, "tenants", tenantID, "users", userID), nil
}

func (harnessFiles) ProjectMemoryDir(ctx context.Context, root, tenantID, workspaceID string) (string, error) {
	if root == "" || tenantID == "" || workspaceID == "" || strings.Contains(workspaceID, "/") || workspaceID == "." || workspaceID == ".." {
		return "", os.ErrInvalid
	}
	return filepath.Join(root, "tenants", tenantID, "workspaces", workspaceID, "runtime", "memory"), nil
}

func (harnessFiles) Lock(ctx context.Context, root string, keys ...string) (func(), error) {
	if locker, ok := ctx.Value(keyLocker).(FileLocker); ok && locker != nil {
		return locker.Lock(ctx, keys)
	}
	return func() {}, nil
}

func (harnessFiles) WriteAtomic(path string, data []byte, perm os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, perm)
}

func openService(t *testing.T, db *gorm.DB, cfg MemoryConfig) *Service {
	t.Helper()
	if cfg.TenantID == "" {
		cfg.TenantID = "default"
	}
	svc, err := New(db, cfg, testDeps())
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func newTestStore(t *testing.T, _, _ time.Duration) *Service {
	t.Helper()
	s, _ := newTestStoreWithDSN(t, 0, 0)
	return s
}

func newTestStoreWithDSN(t *testing.T, _, _ time.Duration) (*Service, string) {
	t.Helper()
	name, err := testdb.NewName()
	if err != nil {
		t.Fatal(err)
	}
	admin, err := gorm.Open(postgres.Open(testPGAdminDSN), &gorm.Config{})
	if err != nil {
		t.Fatalf("连 5433 失败（PG 需先起着）: %v", err)
	}
	if err := admin.Exec("CREATE DATABASE " + name).Error; err != nil {
		t.Fatalf("CREATE DATABASE %s: %v", name, err)
	}
	testdb.RegisterDrop(t, admin, name)
	dsn := testPGDSN(name)
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	if err := MigrateModels(db, "public"); err != nil {
		t.Fatal(err)
	}
	if err := EnsureMemoryViews(db, "public"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE TABLE IF NOT EXISTS runlog_entries (
		id text PRIMARY KEY, session_id text, seq bigint, run_id text, role text, text text, agent text, created_at timestamptz
	)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE TABLE IF NOT EXISTS runs (id text PRIMARY KEY, finished_at timestamptz)`).Error; err != nil {
		t.Fatal(err)
	}
	svc := openService(t, db, MemoryConfig{TenantID: "default", Workspace: "/tmp/ws-test", Extract: true, Recall: true})
	return svc, dsn
}

func secondStoreOn(t *testing.T, dsn string) *Service {
	t.Helper()
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	return openService(t, db, MemoryConfig{TenantID: "default", Extract: true, Recall: true})
}

func newMemoryStore(t *testing.T) *Service {
	t.Helper()
	return newTestStore(t, testLease, testTTL)
}

func (s *Service) count(t *testing.T, model any, query string, args ...any) int64 {
	t.Helper()
	var n int64
	q := s.DB().Model(model)
	if query != "" {
		q = q.Where(query, args...)
	}
	if err := q.Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

func (s *Service) jobOf(t *testing.T, rid RunID) MemoryJob {
	t.Helper()
	var job MemoryJob
	if err := s.DB().Where("run_id = ?", rid).First(&job).Error; err != nil {
		t.Fatalf("memory_jobs(run=%s): %v", rid, err)
	}
	return job
}

func (s *Service) completeRun(t *testing.T, sid SessionID, rid RunID, text string) {
	t.Helper()
	dedup := "postrun:" + string(rid)
	if _, err := s.RegisterMemoryJob(context.Background(), MemoryJobSpec{
		RunID: rid, SessionID: sid, TenantID: testOwner.TenantID, UserID: testOwner.UserID,
		Kind: MemoryJobKindPostrun, TargetLayer: MemoryLayerRecall, Quote: text, DedupKey: &dedup,
	}); err != nil {
		t.Fatal(err)
	}
}

func newRowID(prefix string) (string, error) { return memoryRowID(prefix) }

func newPGFileLocker(db *gorm.DB, timeout time.Duration) FileLocker {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return pgLocker{db: db, timeout: timeout}
}

type pgLocker struct {
	db      *gorm.DB
	timeout time.Duration
}

func unwrapSQLDB(db *gorm.DB) (*sql.DB, error) {
	if db == nil {
		return nil, fmt.Errorf("invalid db")
	}
	pool := db.ConnPool
	if db.Statement != nil && db.Statement.ConnPool != nil {
		pool = db.Statement.ConnPool
	}
	for pool != nil {
		switch p := pool.(type) {
		case *sql.DB:
			return p, nil
		case *qualPool:
			pool = p.inner
		default:
			return nil, fmt.Errorf("invalid db")
		}
	}
	return nil, fmt.Errorf("invalid db")
}

func (l pgLocker) Lock(ctx context.Context, keys []string) (func(), error) {
	sqlDB, err := unwrapSQLDB(l.db)
	if err != nil {
		return nil, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	held := make([]string, 0, len(keys))
	deadline := time.Now().Add(l.timeout)
	for _, key := range keys {
		for {
			var ok bool
			if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, key).Scan(&ok); err != nil {
				_ = conn.Close()
				return nil, err
			}
			if ok {
				held = append(held, key)
				break
			}
			if time.Now().After(deadline) {
				unlockConn(conn, held)
				_ = conn.Close()
				return nil, fmt.Errorf("取写锁超时")
			}
			select {
			case <-ctx.Done():
				unlockConn(conn, held)
				_ = conn.Close()
				return nil, ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			unlockConn(conn, held)
			_ = conn.Close()
		})
	}, nil
}

func unlockConn(conn *sql.Conn, keys []string) {
	for _, key := range keys {
		_, _ = conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock(hashtextextended($1, 0))`, key)
	}
}
