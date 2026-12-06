// 本文件：失败原因那一列的清洗。
//
// 这一列只放**分类后的短词**（HTTP 状态、厂商错误码）——原始错误串不进这一列：
// 原始串可能带请求体、提示词、密钥。
//
// 清洗做两件事：
//
//	① 与**密钥明文**相同的子串换成 ••••（所以清洗函数要拿得到那把密钥——
//	   用户级／组织级的明文密钥在这一刻是有的）；
//	② 截到 200 个字符（按 rune 算，不切坏 UTF-8）。
package calllog

import (
	"strings"
	"unicode/utf8"
)

// MaxErrCodeLen 是失败原因那一列的长度上限（按字符数）。
const MaxErrCodeLen = 200

// MaskedSecret 是密钥被打码后的样子（与仓库里其它地方打码密钥同款）。
const MaskedSecret = "••••"

// SanitizeErrCode 把失败原因洗成能落库的一列。
//
// 顺序：**先换密钥，再截断**——换完长度会变，截断要落在最后。
// 截断可能把密钥的前半段留在末尾，所以截断后再按密钥的头 8 个字符洗一遍
// （密钥短于 8 个字符时不做这一步：那种密钥本来就不该存在）。
func SanitizeErrCode(raw string, secrets ...string) string {
	out := raw
	for _, s := range secrets {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		out = strings.ReplaceAll(out, s, MaskedSecret)
	}
	out = truncateRunes(out, MaxErrCodeLen)
	for _, s := range secrets {
		s = strings.TrimSpace(s)
		if len(s) <= 8 {
			continue
		}
		out = strings.ReplaceAll(out, s[:8], MaskedSecret)
	}
	return out
}

// truncateRunes 截到 n 个字符（rune）。不切坏 UTF-8。
func truncateRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	runes := []rune(s)
	return string(runes[:n])
}
