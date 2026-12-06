// Package calllog 是「模型调用日志」这一侧：每一次模型调用留一行。
//
// 一行回答四个问题：谁调的、哪个模型、用的哪一级配置、token 多少、多久、成没成。
// 第二包的控制台「模型调用」页读这张表（doc/109 §7.6）。
//
// 边界（doc/109 第一包 M7）：
//   - 它不认 tako 的任何包（scripts/check-package-boundaries.sh 是硬规则）；
//   - 它也不认记忆内核——内核把调用信息交给宿主，宿主落库。
//     宿主侧那三个写入点（记忆抽取、向量化、run 的每一次模型调用）各自把一行交过来。
//
// 写入是**尽力而为**：它不在任何业务事务里，写失败只打一条错误日志，绝不影响调用方。
package calllog

import (
	"time"
)

// 用途（purpose）：这一行是哪一格的调用。
const (
	// PurposeAgent 是 run 的模型调用（根代理与子代理都算）。
	PurposeAgent = "agent"
	// PurposeMemoryExtract 是记忆抽取用的对话型模型调用。
	PurposeMemoryExtract = "memory.extract"
	// PurposeEmbedding 是记忆向量化用的 embedding 模型调用。
	PurposeEmbedding = "embedding"
)

// 来源（origin）：这次调用是从哪条链路发出去的。
const (
	// OriginRun 是一场 run 的主链路。
	OriginRun = "run"
	// OriginMemoryJob 是记忆后台任务（抽取、补算）。
	OriginMemoryJob = "memory_job"
	// OriginMemoryQuery 是一次记忆检索里的向量查询。
	OriginMemoryQuery = "memory_query"
)

// 生效级别（level）：这一刻生效的那份配置来自哪一级。
const (
	// LevelUser 是用户自己填的那一格。
	LevelUser = "user"
	// LevelOrg 是组织级（组织的 ModelRef 与组织 Secrets；组织级 memory.extract / embedding 格）。
	LevelOrg = "org"
	// LevelInstance 是实例默认（进程环境里的主模型与密钥）。
	LevelInstance = "instance"
)

// Record 是一次模型调用的一行。
//
// 它同时是**表的一行**（ModelCallLog）与**宿主交给落库口的一行**——
// 同一份字段，不另造第二套。
type Record struct {
	// ID 是这一行的主键：mcl_<ULID>（ULID 大写 Crockford，与内核的行 id 同一套字节格式）。
	ID string `gorm:"column:id;primaryKey;type:text"`
	// TenantID 是租户（组织）。这一列不许空——没有归属的调用记在租户 "default" 下。
	TenantID string `gorm:"column:tenant_id;type:text;not null"`
	// UserID 是用户。这一位调用是替谁发的（run 是发起人，抽取与向量化是记忆的主人）。
	UserID string `gorm:"column:user_id;type:text;not null;default:''"`
	// Purpose 是用途：agent | memory.extract | embedding。
	Purpose string `gorm:"column:purpose;type:text;not null"`
	// Origin 是来源：run | memory_job | memory_query。
	Origin string `gorm:"column:origin;type:text;not null"`
	// Ref 是模型引用（"厂商/模型"）。
	Ref string `gorm:"column:ref;type:text;not null"`
	// KeyFP 是密钥指纹。**指纹，不是密钥**——密钥永不入这一张表。
	KeyFP string `gorm:"column:key_fp;type:text;not null;default:''"`
	// Level 是这一刻生效的级别：user | org | instance。
	Level string `gorm:"column:level;type:text;not null"`
	// RunID 是这场 run 的 id。取不到留空。
	RunID string `gorm:"column:run_id;type:text;not null;default:''"`
	// JobID 是记忆任务 id（抽取与补算有）。取不到留空。
	JobID string `gorm:"column:job_id;type:text;not null;default:''"`
	// PromptTokens 是输入 token 数。
	PromptTokens int `gorm:"column:prompt_tokens;type:integer;not null;default:0"`
	// CompletionTokens 是输出 token 数。
	CompletionTokens int `gorm:"column:completion_tokens;type:integer;not null;default:0"`
	// TotalTokens 是这一次调用的 token 合计。
	TotalTokens int `gorm:"column:total_tokens;type:integer;not null;default:0"`
	// DurationMS 是这一次的耗时（毫秒）。
	DurationMS int `gorm:"column:duration_ms;type:integer;not null"`
	// OK 报告这次调用成没成。
	OK bool `gorm:"column:ok;not null"`
	// ErrCode 是失败原因（**分类后的短词**：HTTP 状态、厂商错误码）。
	// 成功时是空串。原始错误串不进这一列。
	ErrCode string `gorm:"column:error_code;type:text;not null;default:''"`
	// CreatedAt 是这一行的时刻（UTC）。
	CreatedAt time.Time `gorm:"column:created_at;not null"`
}
