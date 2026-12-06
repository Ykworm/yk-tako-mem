// Package modelconfig 是「模型配置真源」这一侧的纯逻辑：三个格（agent /
// memory.extract / embedding）的形状、写入校验、三级解析（用户 → 组织 → 实例）、
// 本地缓存与变更广播。
//
// 边界（doc/109 第一包 M4）：这个包**不认** tako 的任何包。厂商目录、密钥指纹、
// 加密、广播通道、底噪环境、embedding 维度实测都由宿主通过端口递进来——它只问，不自己找。
// 业务码也不在这里：宿主把这里的错误分类翻成 121001–121009。
//
// 三级解析的顺序是这一包存在的理由：
//
//	agent          用户填的 → 组织的 ModelRef → 实例默认（TAKO_MODEL）
//	memory.extract 用户的抽取 → 组织的抽取 → 用户的 agent → 组织的 agent → 实例默认（五跳）
//	embedding      用户填的 → 组织的 → 实例默认（实例默认只在 TAKO_MEMORY_VECTOR=on 时才有）
//
// 「用户只填了 agent 时会不会越过组织配的抽取格」——不会。UserSlot 只查用户自己那一格，
// 跨格回退只发生在 Effective 里。
package modelconfig

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
)

// SlotName 是一格的格名。三个格名逐字固定，中间那个带一个点。
type SlotName string

const (
	// SlotAgent 是给 run、子代理、摘要用的那一格。
	SlotAgent SlotName = "agent"
	// SlotMemoryExtract 是记忆抽取用的那一格（对话型模型）。
	SlotMemoryExtract SlotName = "memory.extract"
	// SlotEmbedding 是记忆向量检索用的那一格。
	SlotEmbedding SlotName = "embedding"
)

// AllSlots 是三个格名，顺序固定：agent → memory.extract → embedding。
var AllSlots = []SlotName{SlotAgent, SlotMemoryExtract, SlotEmbedding}

// ParseSlotName 把请求里的格名解析成一个格名。认不出来的返回 false。
func ParseSlotName(raw string) (SlotName, bool) {
	switch SlotName(strings.TrimSpace(raw)) {
	case SlotAgent:
		return SlotAgent, true
	case SlotMemoryExtract:
		return SlotMemoryExtract, true
	case SlotEmbedding:
		return SlotEmbedding, true
	}
	return "", false
}

// Level 是生效的级别。
type Level string

const (
	// LevelUser 是用户自己填的那一级。
	LevelUser Level = "user"
	// LevelOrg 是组织填的那一级。
	LevelOrg Level = "org"
	// LevelInstance 是实例默认（TAKO_MODEL 那套）。
	LevelInstance Level = "instance"
	// LevelNone 是此刻没有任何生效配置（embedding 没配时就是它）。
	LevelNone Level = "none"
)

// Slot 是一格的内容。三个格同形。
//
// APIKey 是明文：只在内存里待着，不进日志、不进广播、不进任何返回。
type Slot struct {
	// Ref 是「厂商/模型」。厂商是第一个斜杠前的部分，模型 id 是后面全部。
	Ref string
	// BaseURL 是自定义地址。留空 = 用厂商目录里的默认地址（再认实例环境变量的 *_BASE_URL）。
	BaseURL string
	// Protocol 是空串 / openai / anthropic。只在 BaseURL 非空时有意义。
	Protocol string
	// APIKey 是这一格自己的密钥。明文。
	APIKey string
}

// Effective 是一次解析的结果。
type Effective struct {
	// Slot 是被问的那一格。
	Slot SlotName
	// Level 是生效的级别。
	Level Level
	// Origin 是**客户端缓存**的命名空间：用户级 "u:<租户>\x00<用户>"；组织级 "t:<租户>"；实例级 "i"。
	// 用户级带用户，是为了让同一租户里两个填了同一把模型但密钥不同的人各拿各的客户端。
	Origin string
	// Record 是生效的那一份（密钥明文只在内存里）。
	Record Slot
	// Fingerprint 是生效那份的密钥指纹。密钥换了它就变——版本号靠它，不靠密钥明文。
	Fingerprint string
	// Version 是生效记录内容哈希 + 组织配置原文哈希的前 16 位十六进制。
	// 组织配置任何一项变了它就变——环境里有组织的密钥。
	Version string
	// Via 标出生效的记录来自哪一格。memory.extract 的五跳里，
	// 「组织的 agent」与「实例默认」都记 agent；agent 格自己也是 agent。
	Via SlotName
}

// UserOrigin 是用户级的缓存命名空间。带用户 id：同租户两人各填各的，不能共用一个客户端。
func UserOrigin(tenantID, userID string) string {
	return "u:" + tenantID + "\x00" + userID
}

// OrgOrigin 是组织级的缓存命名空间。
func OrgOrigin(tenantID string) string {
	return "t:" + tenantID
}

// InstanceOrigin 是实例默认的缓存命名空间。
const InstanceOrigin = "i"

// OriginTag 是**回给前端**的那一档命名空间（契约 §3）：用户级 "u:<租户id>"、
// 组织级 "t:<租户id>"、实例级 "i"。它与 Effective.Origin 不是同一个东西：
// Effective.Origin 还要带用户 id 参与客户端缓存键。
func OriginTag(level Level, tenantID string) string {
	switch level {
	case LevelUser:
		return "u:" + tenantID
	case LevelOrg:
		return "t:" + tenantID
	case LevelInstance:
		return InstanceOrigin
	}
	return ""
}

// SlotProvider 取 ref 里第一个斜杠前的厂商部分。
func SlotProvider(ref string) string {
	if i := strings.Index(ref, "/"); i > 0 {
		return ref[:i]
	}
	return ""
}

// SlotModelID 取 ref 里第一个斜杠后的模型部分。模型 id 自己可以再含斜杠。
func SlotModelID(ref string) string {
	if i := strings.Index(ref, "/"); i > 0 {
		return ref[i+1:]
	}
	return ""
}

// CustomTag 是自定义地址那一格的厂商标签：u + sha256(租户 \x00 用户 \x00 格) 的前 12 位十六进制。
//
// 确定性：同一个人同一格永远拿到同一个标签，于是客户端缓存键稳定，进程重启也不会变。
// 长度固定 13 个字符（u + 12 位），落在厂商目录解析认得的变量名形状里。
func CustomTag(tenantID, userID string, slot SlotName) string {
	sum := sha256.Sum256([]byte(tenantID + "\x00" + userID + "\x00" + string(slot)))
	return "u" + hex.EncodeToString(sum[:6])
}

// CustomToken 是自定义厂商标签的环境变量形式（大写下划线）。
func CustomToken(tag string) string {
	return strings.ToUpper(strings.ReplaceAll(tag, "-", "_"))
}

// 错误分类：宿主把这里每一类翻成一个业务码（121001–121009）。
//
// 这里只做分类，不带业务码——业务码属于 tako，不属于这个包。
var (
	// ErrInvalidSlot 是格名不认（121001）。
	ErrInvalidSlot = errors.New("格名不是 agent / memory.extract / embedding 之一")
	// ErrInvalidRef 是模型引用格式不对（121002）。
	ErrInvalidRef = errors.New("模型引用格式不对")
	// ErrInvalidBaseURL 是地址不合法（121003）。
	ErrInvalidBaseURL = errors.New("地址不合法")
	// ErrPrivateAddress 是地址指向环回／内网／链路本地／未指定地址，而实例没放开（121003）。
	ErrPrivateAddress = errors.New("这个地址是内网地址，实例没有放开")
	// ErrInvalidAPIKey 是密钥格式不对（121004）。
	ErrInvalidAPIKey = errors.New("密钥格式不对")
	// ErrKeyChanged 是「保留旧密钥」但厂商或地址变了（121005）。
	ErrKeyChanged = errors.New("厂商或地址变了，不能保留旧密钥")
	// ErrProviderUnknown 是厂商不在目录里又没有填地址（121002）。
	ErrProviderUnknown = errors.New("这个厂商不在目录里，要填地址")
	// ErrInvalidProtocol 是协议名不认（121002）。
	ErrInvalidProtocol = errors.New("协议只认 openai 或 anthropic")
	// ErrEmbedProbe 是 embedding 格实测不通过（121009）。
	ErrEmbedProbe = errors.New("embedding 模型实测不通过")
	// ErrEmbedDimTooLarge 是 embedding 维度超过能建索引的上限（121009）。
	ErrEmbedDimTooLarge = errors.New("embedding 维度超过上限")
	// ErrNotMember 是这位用户不是本组织成员（121007）。
	ErrNotMember = errors.New("这位用户不是本组织成员")
	// ErrForbidden 是改的不是自己的格，又不是本组织管理员（121006）。
	ErrForbidden = errors.New("只能改自己的模型配置")
	// ErrNotWired 是模型配置模块没有装配（121008）。
	ErrNotWired = errors.New("模型配置模块没有装配")
)
