// 本文件：写入前校验表的逐行单测（doc/109 M4 §「写入前校验」）。
//
// 每一行一条用例。行是「不过就拒」的那种——松了的后果是「存进去了但跑起来连不上」，
// 而那种错在用户那边看不见。
package modelconfig

import (
	"context"
	"strings"
	"testing"
)

func TestValidateRef(t *testing.T) {
	cases := []struct {
		name string
		ref  string
		ok   bool
	}{
		{"正常的厂商/模型", "openai/gpt-4o", true},
		{"模型 id 自己含斜杠", "deepseek/deepseek-chat/v1", true},
		{"厂商带短横与下划线", "tencent-coding-plan/hunyuan", true},
		{"空", "", false},
		{"没有厂商前缀的裸模型名", "gpt-4o", false},
		{"厂商大写", "OpenAI/gpt-4o", false},
		{"厂商以短横开头", "-openai/gpt-4o", false},
		{"模型 id 为空", "openai/", false},
		{"模型 id 带空格", "openai/gpt 4o", false},
		{"模型 id 带问号", "openai/gpt?4o", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRef(tc.ref)
			if tc.ok && err != nil {
				t.Fatalf("ValidateRef(%q) = %v, want nil", tc.ref, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("ValidateRef(%q) = nil, want 拒绝", tc.ref)
			}
			if !tc.ok && !strings.Contains(err.Error(), "模型引用") {
				t.Fatalf("ValidateRef(%q) 报错文案 = %q, want 含「模型引用」", tc.ref, err.Error())
			}
		})
	}
}

func TestNormalizeBaseURL(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
		ok   bool
	}{
		{"留空", "", "", true},
		{"https", "https://gw.example.com/v1", "https://gw.example.com/v1", true},
		{"http", "http://gw.example.com/v1", "http://gw.example.com/v1", true},
		{"末尾斜杠去掉", "https://gw.example.com/v1/", "https://gw.example.com/v1", true},
		{"多个末尾斜杠都去掉", "https://gw.example.com/v1///", "https://gw.example.com/v1", true},
		{"不是 http", "ftp://gw.example.com", "", false},
		{"没有主机名", "https:///v1", "", false},
		{"带查询串", "https://gw.example.com/v1?a=1", "", false},
		{"带片段", "https://gw.example.com/v1#x", "", false},
		{"带用户名密码", "https://u:p@gw.example.com/v1", "", false},
		{"不是 URL", "gw.example.com", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeBaseURL(tc.in)
			if tc.ok && err != nil {
				t.Fatalf("NormalizeBaseURL(%q) = %v, want nil", tc.in, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("NormalizeBaseURL(%q) = nil, want 拒绝", tc.in)
			}
			if tc.ok && got != tc.want {
				t.Fatalf("NormalizeBaseURL(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestValidateAPIKey(t *testing.T) {
	cases := []struct {
		name string
		key  string
		ok   bool
	}{
		{"空（本地模型不要密钥）", "", true},
		{"普通密钥", "sk-member-7f3a", true},
		{"512 个字符", strings.Repeat("k", 512), true},
		{"513 个字符", strings.Repeat("k", 513), false},
		{"含空格", "sk member", false},
		{"含制表符", "sk\tmember", false},
		{"含换行", "sk\nmember", false},
		{"含控制字符", "sk\x01member", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateAPIKey(tc.key)
			if tc.ok && err != nil {
				t.Fatalf("ValidateAPIKey = %v, want nil", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("ValidateAPIKey = nil, want 拒绝")
			}
		})
	}
}

func TestValidateProtocol(t *testing.T) {
	for _, ok := range []string{"", "openai", "anthropic"} {
		if err := ValidateProtocol(ok); err != nil {
			t.Fatalf("ValidateProtocol(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"OpenAI", "openai2", "gemini", " openai"} {
		if err := ValidateProtocol(bad); err == nil {
			t.Fatalf("ValidateProtocol(%q) = nil, want 拒绝", bad)
		}
	}
}

func TestCheckOutboundAddress(t *testing.T) {
	lookup := func(host string) []string {
		switch host {
		case "gw.internal":
			return []string{"10.0.0.7"}
		case "gw.public":
			return []string{"93.184.216.34"}
		}
		return nil
	}
	lookupFn := func(ctx context.Context, host string) ([]string, error) {
		return lookup(host), nil
	}
	cases := []struct {
		name    string
		url     string
		policy  AddressPolicy
		wantErr bool
	}{
		{"公网地址放行", "https://gw.public/v1", AddressPolicy{}, false},
		{"字面环回地址拒绝", "http://127.0.0.1:8080/v1", AddressPolicy{}, true},
		{"字面内网地址拒绝", "http://10.1.2.3/v1", AddressPolicy{}, true},
		{"字面链路本地地址拒绝", "http://169.254.1.1/v1", AddressPolicy{}, true},
		{"字面未指定地址拒绝", "http://0.0.0.0:9000/v1", AddressPolicy{}, true},
		{"解析到内网的域名拒绝", "https://gw.internal/v1", AddressPolicy{}, true},
		{"解析到公网的域名放行", "https://gw.public/v1", AddressPolicy{}, false},
		{"放开开关后内网放行", "http://10.1.2.3/v1", AddressPolicy{AllowPrivate: true}, false},
		{"放开开关后环回也放行", "http://127.0.0.1:8080/v1", AddressPolicy{AllowPrivate: true}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckOutboundAddress(context.Background(), tc.url, tc.policy, lookupFn)
			if tc.wantErr && err == nil {
				t.Fatalf("CheckOutboundAddress(%q) = nil, want 拒绝", tc.url)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("CheckOutboundAddress(%q) = %v, want nil", tc.url, err)
			}
		})
	}
}

func TestCheckOutboundAddressLookupFailsAllows(t *testing.T) {
	// 解析失败是网络问题，不是「这个地址不安全」的证据——放行。
	boom := func(ctx context.Context, host string) ([]string, error) {
		return nil, context.DeadlineExceeded
	}
	if err := CheckOutboundAddress(context.Background(), "https://gw.example.com/v1", AddressPolicy{}, boom); err != nil {
		t.Fatalf("解析失败应放行，得到 %v", err)
	}
}

func TestCustomTagIsDeterministicAndFixedLength(t *testing.T) {
	a := CustomTag("t1", "u1", SlotAgent)
	b := CustomTag("t1", "u1", SlotAgent)
	if a != b {
		t.Fatalf("CustomTag 不确定：%q vs %q", a, b)
	}
	if len(a) != 13 {
		t.Fatalf("CustomTag = %q, want 13 个字符（u + 12 位十六进制）", a)
	}
	if CustomTag("t1", "u2", SlotAgent) == a {
		t.Fatalf("不同用户算出了同一个标签")
	}
	if CustomTag("t1", "u1", SlotMemoryExtract) == a {
		t.Fatalf("不同格算出了同一个标签")
	}
	// 标签要落在厂商目录解析认得的变量名形状里（大写字母数字与下划线）。
	token := CustomToken(a)
	for _, r := range token {
		if !(r >= 'A' && r <= 'Z') && !(r >= '0' && r <= '9') && r != '_' {
			t.Fatalf("CustomToken(%q) = %q，含目录不认的字符 %q", a, token, r)
		}
	}
}

func TestSlotProviderAndModelID(t *testing.T) {
	if got := SlotProvider("deepseek/deepseek-chat/v1"); got != "deepseek" {
		t.Fatalf("SlotProvider = %q, want deepseek", got)
	}
	if got := SlotModelID("deepseek/deepseek-chat/v1"); got != "deepseek-chat/v1" {
		t.Fatalf("SlotModelID = %q, want deepseek-chat/v1", got)
	}
	if got := SlotProvider("gpt-4o"); got != "" {
		t.Fatalf("SlotProvider(裸名) = %q, want 空", got)
	}
}
