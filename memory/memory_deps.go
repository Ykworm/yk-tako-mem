package memory

import (
	"context"
	"errors"
	"io/fs"
	"time"

	"github.com/cloudwego/eino/components/model"
	"gorm.io/gorm"
)

// ErrModelUnwired 表示这份 Store 还没 SetTenantModels。
// 抽取器看到它就退回启动时给的 getModel，不把它当成「这个租户解析失败」。
var ErrModelUnwired = errors.New("租户模型未装配")

// Viewer 是「谁在看」。M2 清单是 TenantID / UserID / WorkspaceID 三格。
// M1 还带着今天 ctx 上的两条通道，合成一格会改 SQL：
//
//   - HasPrincipal + TenantID/UserID：principalFromCtx 那条（工具和 run 内）。
//     HasPrincipal 只表示 ctx 里放了 principal，不要求 UserID 非空——
//     和「忽略 principalFromCtx 的 ok、直接用返回值」同一口径。
//   - WorkspacePresent / WorkspaceRootOK / WorkspaceID / WorkspaceTenant：
//     workspaceFrom。Root 为空时 workspaceFrom 的 ok 是 false，但 WorkspaceID 仍可读。
//   - Scope / ScopeTenant / ScopeUser / ScopeActive：dataScope（HTTP 观测口）。
//     Scope=="tenant" 是管理员看本租户全员，不能用「UserID 为空」冒充。
type Viewer struct {
	TenantID         string
	UserID           string
	HasPrincipal     bool
	WorkspaceID      string
	WorkspaceTenant  string
	WorkspacePresent bool
	WorkspaceRootOK  bool
	Scope            string
	ScopeTenant      string
	ScopeUser        string
	ScopeActive      bool
}

// RunlogAnchor 是 inrun 抽取的锚点。今天的查询按 run_id + seq 窗口取，不按 session。
type RunlogAnchor struct {
	RunID RunID
	Seq   int64
}

// RunlogLine 是交给抽取器的一行运行记录。Content 是原文（RunlogEntry.Text），
// Agent 非空时渲染成「助手(名字)」。
type RunlogLine struct {
	Role      string
	Content   string
	Agent     string
	Seq       int64
	CreatedAt time.Time
}

// RunlogReader 是内核读运行记录的唯一口。SQL 写在表的主人这边（hostRunlog）。
type RunlogReader interface {
	// EvidenceColumnSQL 返回嵌进词面检索的证据时间子查询，不含列别名。
	EvidenceColumnSQL() string
	EvidenceTime(ctx context.Context, db *gorm.DB, runID RunID, seq int64) (time.Time, bool, error)
	Window(ctx context.Context, db *gorm.DB, anchor RunlogAnchor, n int) ([]RunlogLine, error)
	Trajectory(ctx context.Context, db *gorm.DB, runID RunID) ([]RunlogLine, error)
}

// TenantSettings 是内核要的组织设置。
type TenantSettings interface {
	ResidentRunes(ctx context.Context, tenantID string) (int, error)
}

// FileOps 是 markdown 模式的文件面。
// Lock 比 M2 清单多一个 root：锁目录要靠它（或 ctx 里的租户根）算出来，
// 不传的话 TenantRoot 为空时会落到另一条路径。
type FileOps interface {
	UserDir(ctx context.Context, root, tenantID, userID string) (string, error)
	ProjectMemoryDir(ctx context.Context, root, tenantID, workspaceID string) (string, error)
	Lock(ctx context.Context, root string, keys ...string) (unlock func(), err error)
	WriteAtomic(path string, data []byte, perm fs.FileMode) error
}

// RunBox 是工具执行时这场 run 的位置（noteBox 里的 run / session / 用户原话 seq）。
type RunBox struct {
	RunID     RunID
	SessionID SessionID
	UserSeq   int64
}

// ModelCall 是一次模型调用的记录，交给 Deps.Calls。
//
// 抽取那一路**不在内核记**：内核的 Deps.Model 只返回一个 model.BaseChatModel，
// 拿不到「生效级别」与「密钥指纹」——那一路由宿主在解析那一层包（宿主本来就知道）。
// 内核只记自己发出去的调用：向量化（EmbedBatch）。
type ModelCall struct {
	TenantID, UserID  string
	Purpose, Origin   string
	Ref, KeyFP, Level string
	RunID, JobID      string
	PromptTokens      int
	CompletionTokens  int
	TotalTokens       int
	DurationMS        int
	OK                bool
	ErrCode           string
}

// Deps 是内核向外面要的东西，New 时一次给齐。
//
// M6 加了四个口（向量臂）：Embedder / Spaces / Workspaces / Index；M7 加 Calls。
type Deps struct {
	Identity func(ctx context.Context) (Viewer, bool)
	Model    func(ctx context.Context, tenantID, userID string) (model.BaseChatModel, error)
	Runlog   RunlogReader
	Tenant   TenantSettings
	Files    FileOps
	Now      func() time.Time
	// Run 是工具路径上取本场 run 的口。没有 noteBox 时 ok=false。
	Run func(ctx context.Context) (RunBox, bool)
	// DDLLock 包住启动期建索引。空 = 直接执行（测试）。
	DDLLock func(db *gorm.DB, fn func(*gorm.DB) error) error

	// ── M6：向量臂 ──

	// Embedder 给一位用户取他此刻生效的 embedding 客户端与它所属的索引空间身份。
	// 没配 embedding 时 ok=false——调用方退回纯词面，行为与今天一致。
	Embedder EmbedderSource
	// Spaces 回答「这个租户里谁在用 embedding、都在哪些空间」。
	// 写一条 scope='workspace' 的记忆时，要给每个正在用的空间各补一份向量。
	// nil = 没有别的空间（补算只补发起人自己的空间）。
	Spaces SpacesPort
	// Workspaces 列一位用户可见的项目。补算任务要把项目域的记忆一起补。
	// nil = 没有项目域。
	Workspaces WorkspaceLister
	// Index 是向量索引的存放处：第一包只有 PG 一份实现。
	// nil = 向量臂没装（纯词面检索）。
	Index VectorIndex
	// Calls 是模型调用日志的出口（M7 接）。nil = 不记。
	Calls func(ModelCall)
}

func (s *Service) viewer(ctx context.Context) Viewer {
	if s == nil || s.deps.Identity == nil {
		return Viewer{}
	}
	v, _ := s.deps.Identity(ctx)
	return v
}

// visibilityIDs 复刻 memoryVisibilityArgs：principal 的租户/人，加上项目 id。
// 不叠 dataScope——那一层只在词面检索里盖上去。
func (s *Service) visibilityIDs(ctx context.Context) (tenantID, userID, workspaceID string) {
	v := s.viewer(ctx)
	if v.HasPrincipal {
		tenantID, userID = v.TenantID, v.UserID
	}
	if v.WorkspacePresent && v.WorkspaceID != "" {
		workspaceID = v.WorkspaceID
	}
	return tenantID, userID, workspaceID
}

// searchIDs 是词面检索的身份：先 visibilityIDs，再按观测口的 scope 盖一层。
// scope=tenant 把 user 维放开（userID 空串）。
func (s *Service) searchIDs(ctx context.Context) (tenantID, userID, workspaceID string) {
	v := s.viewer(ctx)
	if v.HasPrincipal {
		tenantID, userID = v.TenantID, v.UserID
	}
	if v.WorkspacePresent && v.WorkspaceID != "" {
		workspaceID = v.WorkspaceID
	}
	if v.ScopeActive {
		tenantID = v.ScopeTenant
		switch {
		case v.Scope == "tenant":
			userID = ""
		case v.ScopeUser != "":
			userID = v.ScopeUser
		}
	}
	return tenantID, userID, workspaceID
}

func (s *Service) tenantOf(ctx context.Context) string {
	v := s.viewer(ctx)
	if v.WorkspaceRootOK && v.WorkspaceTenant != "" {
		return v.WorkspaceTenant
	}
	if v.HasPrincipal && v.UserID != "" {
		return v.TenantID
	}
	return ""
}

func (s *Service) userOf(ctx context.Context) string {
	v := s.viewer(ctx)
	if v.HasPrincipal && v.UserID != "" {
		return v.UserID
	}
	return ""
}

func (s *Service) workspaceOf(ctx context.Context) string {
	v := s.viewer(ctx)
	if v.WorkspaceRootOK {
		return v.WorkspaceID
	}
	return ""
}
