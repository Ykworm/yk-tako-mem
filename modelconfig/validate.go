// 本文件：写入前的校验表（doc/109 M4 §「写入前校验」）。
//
// 每一行都有对应的单测（validate_test.go）。规则宁可严一点也不可松：
// 松了的后果是「存进去了但跑起来连不上」，而那种错在用户那边看不见。
package modelconfig

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
)

// refRe 是模型引用的形状：厂商/模型。厂商是第一个斜杠前的部分（小写字母数字、-、_），
// 模型 id 是后面全部（模型 id 自己可以再含斜杠）。
var refRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}/[A-Za-z0-9._:/-]{1,127}$`)

// maxAPIKeyLen 是密钥的最大长度。
const maxAPIKeyLen = 512

// MaxEmbedDim 是能建向量索引的维度上限。超过它 pgvector 建不了 HNSW（doc/109 M4 校验表）。
const MaxEmbedDim = 2000

// ValidateRef 校验模型引用。格式不对返回 ErrInvalidRef。
func ValidateRef(ref string) error {
	if !refRe.MatchString(ref) {
		return ErrInvalidRef
	}
	return nil
}

// ValidateProtocol 校验协议名。只认空串、openai、anthropic。
func ValidateProtocol(protocol string) error {
	switch protocol {
	case "", "openai", "anthropic":
		return nil
	}
	return ErrInvalidProtocol
}

// ValidateAPIKey 校验密钥格式：0–512 个字符，不含空白与控制字符。
//
// 能不能留空不由这里定——由本地试解析定（本地模型不要密钥）。
func ValidateAPIKey(key string) error {
	if len(key) > maxAPIKeyLen {
		return fmt.Errorf("%w：密钥太长了（上限 %d 个字符）", ErrInvalidAPIKey, maxAPIKeyLen)
	}
	for _, r := range key {
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' || r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w：密钥里不能有空格或控制字符", ErrInvalidAPIKey)
		}
	}
	return nil
}

// NormalizeBaseURL 校验并归一地址：留空就留空；否则必须是 http/https 的合法 URL，
// 不带查询串与片段，末尾斜杠去掉。
func NormalizeBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
		return "", fmt.Errorf("%w：地址要以 http:// 或 https:// 开头", ErrInvalidBaseURL)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w：%v", ErrInvalidBaseURL, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("%w：只支持 http 与 https", ErrInvalidBaseURL)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("%w：地址里没有主机名", ErrInvalidBaseURL)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("%w：地址里不能带用户名与密码", ErrInvalidBaseURL)
	}
	if parsed.RawQuery != "" || parsed.ForceQuery {
		return "", fmt.Errorf("%w：地址里不能带查询串", ErrInvalidBaseURL)
	}
	if parsed.Fragment != "" {
		return "", fmt.Errorf("%w：地址里不能带片段", ErrInvalidBaseURL)
	}
	return strings.TrimRight(trimmed, "/"), nil
}

// AddressPolicy 是出站地址政策。
type AddressPolicy struct {
	// AllowPrivate 是实例开关（TAKO_MODEL_URL_ALLOW_PRIVATE=on，或 -dev 模式）放开后的口径。
	AllowPrivate bool
}

// HostLookup 把主机名解析成 IP。测试注入假的，生产用 net.DefaultResolver。
type HostLookup func(ctx context.Context, host string) ([]string, error)

// CheckOutboundAddress 做出站校验：主机解析出来的 IP 里只要有环回／内网／链路本地／
// 未指定地址就拒绝（121003）。
//
// 为什么查 IP 而不是查字面：域名可以指向内网（http://gw.corp/…），字面看不出来。
// 解析不出来时**放行**——解析失败是网络问题，不是「这个地址不安全」的证据；
// 真要卡死解析失败，用户连填一个自己的域名都不行。
func CheckOutboundAddress(ctx context.Context, rawURL string, policy AddressPolicy, lookup HostLookup) error {
	if policy.AllowPrivate {
		return nil
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w：%v", ErrInvalidBaseURL, err)
	}
	host := parsed.Hostname()
	if host == "" {
		return fmt.Errorf("%w：地址里没有主机名", ErrInvalidBaseURL)
	}
	if ip := net.ParseIP(host); ip != nil {
		if isPrivateIP(ip) {
			return fmt.Errorf("%w：%s", ErrPrivateAddress, host)
		}
		return nil
	}
	if lookup == nil {
		return nil
	}
	ips, err := lookup(ctx, host)
	if err != nil {
		return nil
	}
	for _, raw := range ips {
		ip := net.ParseIP(strings.TrimSpace(raw))
		if ip == nil {
			continue
		}
		if isPrivateIP(ip) {
			return fmt.Errorf("%w：%s 解析到 %s", ErrPrivateAddress, host, ip)
		}
	}
	return nil
}

// isPrivateIP 认环回／内网／链路本地／未指定地址。
func isPrivateIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
		return true
	}
	// 100.64.0.0/10（运营商级 NAT）与 169.254.0.0/16 之外的保留段一律当内网。
	if v4 := ip.To4(); v4 != nil {
		if v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
			return true
		}
	}
	return false
}
