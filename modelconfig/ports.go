// 本文件：modelconfig 向宿主要的六个口。
//
// 为什么要端口：这个包不认 tako 的任何包（scripts/check-package-boundaries.sh 是硬规则），
// 所以厂商目录、底噪环境、加解密、广播、embedding 实测都得由宿主递进来——它只问，不自己找。
// 每一类宿主实现的真身在宿主那边（internal/config / internal/runengine / third_party 的 memory 包）。
package modelconfig

import (
	"context"
	"time"
)

// OrgSource 读组织级的配置。
//
// 组织级不是一张新表：它是 tenant_settings 里的 JSON（runtimeConfig），
// 宿主按格读出来递进来。
type OrgSource interface {
	// LookupOrgSlot 读组织级的某一格（memory.extract / embedding）。
	// found=false = 这一格没配。version 是组织配置原文的哈希（缓存版本要用）。
	LookupOrgSlot(ctx context.Context, tenantID string, slot SlotName) (Slot, bool, string, error)
	// LookupOrgAgent 读组织的 agent 档（组织 ModelRef）。found=false = 组织没配 ModelRef。
	// 它的密钥来自组织 Secrets，不在这份记录里——记录里只有引用。
	LookupOrgAgent(ctx context.Context, tenantID string) (Slot, bool, string, error)
}

// Sealer 加解密与指纹。
//
// 宿主的实现包住 sealSecret / unsealSecret；指纹沿用 internal/config 里算 KeyFP 的那个函数
// （modelregistry.go 的 keyFingerprint）——**不许另发明一个哈希**。
type Sealer interface {
	// Seal 封存明文。空串原样返回。
	Seal(plain string) (string, error)
	// Open 解开封存值。没封过的原样返回。
	Open(sealed string) (string, error)
	// Fingerprint 算密钥指纹。空串返回空串。
	Fingerprint(plain string) string
}

// Bus 是变更广播。
//
// 宿主的实现包住 Redis 的 PUBLISH / SUBSCRIBE；测试用进程内的。
type Bus interface {
	// Publish 发一条。发不出去由调用方决定要不要当失败——广播是尽力而为的。
	Publish(ctx context.Context, channel string, msg []byte) error
	// Subscribe 订阅一个频道。返回的 stop 用来停订阅。
	Subscribe(ctx context.Context, channel string, handle func(msg []byte)) (stop func(), err error)
}

// EnvProvider 给一次解析提供底噪环境（平台环境 + 组织 Secrets）。
//
// 底噪是「这一格之外的东西」。用户级那一档**不带组织 Secrets 里的 *_BASE_URL**——
// 成员自己的密钥不该被发到管理员填的地址去。
type EnvProvider interface {
	// BaseEnv 返回这次解析的底噪，KEY=VALUE 的有序列表。后出现的同名键盖住前面的。
	BaseEnv(ctx context.Context, tenantID string, level Level) ([]string, error)
}

// LocalResolver 是「本地试解析」口：拿一格的引用与环境变量对，解析成厂商与模型。
//
// 纯本地：读厂商目录与环境变量，不发网络请求。宿主的实现包住 internal/config 的
// ResolveModelWithRef。
type LocalResolver interface {
	// ResolveLocal 解析一条引用。env 是这次解析用的完整环境（底噪已叠好）。
	ResolveLocal(ctx context.Context, ref string, env map[string]string) (LocalResolved, error)
	// Provider 查厂商目录。目录里没有这家厂商时 ok=false。
	Provider(ctx context.Context, id string) (ProviderInfo, bool)
}

// LocalResolved 是本地试解析的结果。
type LocalResolved struct {
	// Provider 是厂商 id。
	Provider string
	// ModelID 是模型 id（不含厂商前缀）。
	ModelID string
	// BaseURL 是解析出来的地址。
	BaseURL string
	// Protocol 是解析出来的协议。
	Protocol string
}

// ProviderInfo 是厂商目录里的一家厂商。
type ProviderInfo struct {
	// ID 是厂商 id。
	ID string
	// APIKeyEnv 是这家厂商的密钥环境变量名（目录里的）。目录里没有这家厂商时是空串。
	APIKeyEnv string
	// BaseURL 是目录里的默认地址。
	BaseURL string
	// Protocol 是目录里的默认协议。
	Protocol string
}

// Prober 是 embedding 模型的维度实测口。
//
// 宿主的实现转调 memory 包的 embedding 客户端（memory/embedding.go 的 ProbeDim）。
type Prober interface {
	// ProbeDim 打一次最小真实调用，返回向量维度。调不通就让错误上抛。
	ProbeDim(ctx context.Context, in ProbeInput) (int, error)
}

// ProbeInput 是维度实测的入参。
type ProbeInput struct {
	// BaseURL 是 OpenAI 兼容的地址（带 /v1）。
	BaseURL string
	// APIKey 是密钥明文。
	APIKey string
	// Model 是模型 id（不含厂商前缀）。
	Model string
	// Timeout 是这次调用的超时。
	Timeout time.Duration
}

// SpaceEnsurer 是索引空间的钩子。
//
// 宿主给的是**真实现**：建表、建 HNSW 索引、写登记表，一步做完、幂等（doc/109 M6）。
// 返回的空间号由 SpaceID(Ref, BaseURL) 决定——宿主与内核算出的是同一个值。
type SpaceEnsurer interface {
	// EnsureSpace 保证这个空间存在，返回空间号。
	EnsureSpace(ctx context.Context, in EnsureSpaceInput) (string, error)
}

// EnsureSpaceInput 是建空间的入参。
type EnsureSpaceInput struct {
	TenantID string
	UserID   string
	Slot     SlotName
	// Ref 是 embedding 模型引用（"厂商/模型"）。
	Ref string
	// BaseURL 是**这一格自己填的地址**（留空 = 厂商目录里的默认地址）。
	// 它与 Ref 一起决定空间号（SpaceID）：同引用同地址 → 同一个空间；
	// 地址不同（各人填了同一个模型但各指各的服务）→ 不同的空间。
	// 注意：这里给的是**格记录里的**地址，不是实测时用的那个（实测用解析后的地址）。
	// 空间号必须由「这一格是什么」决定，不能由「这次解析算出了什么」决定——
	// 否则同一个人换个时刻解析出的结果不同，就会落进两个空间。
	BaseURL string
	// Dim 是实测出来的向量维度。建表时定死。
	Dim int
}
