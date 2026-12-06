// 本文件：记忆内核自带的 embedding 客户端（doc/109 M5 第 3 条）。
//
// 为什么自己带一份而不共用对话检索那一份：doc/104 §4.3 第 4 条——记忆不许 import 对话检索。
// 逻辑照 internal/dialogue/dialogue_embedding.go 抄（OpenAI 兼容 /embeddings 的批量调用、
// 响应校验与维度指纹）。
//
// 维度指纹：ProbeDim 打一次最小真实调用，把返回维度**锁进进程**；之后每次 EmbedBatch
// 校验每条向量长度 == 锁定维度，不符 = 永久错误（模型或维度变了，重试没有意义）。
//
// BaseURL 要求带 `/v1`（OpenAI 兼容的地址形状）；末尾斜杠会被去掉。
package memory

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// embedding 的节奏。批次上限是**本地拒绝**：超了直接报错，不截断（截断会让检索语义悄悄变化）。
const (
	defaultEmbedBatchSize = 8
	defaultEmbedTimeout   = 30 * time.Second
)

// Embed 错误分类。
const (
	// EmbedErrUnavailable 是网络/429/5xx：瞬时，退避后重试。
	EmbedErrUnavailable = "embedding_unavailable"
	// EmbedErrBadResponse 是 2xx 但形状不对、或其它 4xx：永久。
	EmbedErrBadResponse = "embedding_bad_response"
	// EmbedErrDimMismatch 是维度与锁定指纹不符：永久（模型或维度变了）。
	EmbedErrDimMismatch = "embedding_dim_mismatch"
	// EmbedErrOverLimit 是超批次上限：永久（调用方必须先分批）。
	EmbedErrOverLimit = "embedding_over_limit"
)

// EmbedError 是 embedding 客户端的错误。Permanent=true 表示重试没有意义。
type EmbedError struct {
	Class     string
	Permanent bool
	Cause     error
}

func (e *EmbedError) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause == nil {
		return e.Class
	}
	return e.Class + ": " + e.Cause.Error()
}

// Unwrap 让 errors.Is / errors.As 能摸到里层。
func (e *EmbedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// EmbedConfig 是 embedding 客户端的连接口径。
type EmbedConfig struct {
	// BaseURL 是 OpenAI 兼容的地址，要求带 /v1。
	BaseURL string
	// APIKey 是密钥。没有的地址（本地模型）留空。
	APIKey string
	// Model 是模型 id（不含厂商前缀）。
	Model string
	// Timeout 是单次调用超时。0 = 30 秒。
	Timeout time.Duration
	// BatchSize 是单次请求的条数上限。0 = 8。
	BatchSize int
}

// Embedder 是 OpenAI 兼容的 embedding 客户端。
type Embedder struct {
	cfg EmbedConfig
	hc  *http.Client

	mu  sync.Mutex
	dim int // 维度指纹：ProbeDim 首次真实调用锁定；0 = 未锁定
}

// NewEmbedder 造一个客户端。
func NewEmbedder(cfg EmbedConfig) *Embedder {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultEmbedTimeout
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultEmbedBatchSize
	}
	return &Embedder{cfg: cfg, hc: &http.Client{Timeout: cfg.Timeout}}
}

// Dim 返回已锁定的维度（0 = 未锁定）。
func (e *Embedder) Dim() int {
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dim
}

// lockDim 锁定维度指纹；与已锁值不符报永久错（模型/维度变了必须显式重建索引，
// 不能让同一空间里混写两种维度）。
func (e *Embedder) lockDim(d int) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.dim == 0 {
		e.dim = d
		return nil
	}
	if e.dim != d {
		return &EmbedError{Class: EmbedErrDimMismatch, Permanent: true,
			Cause: fmt.Errorf("embedding 维度指纹 %d ≠ 本次响应维度 %d", e.dim, d)}
	}
	return nil
}

// embedRequest / embedResponse 是 OpenAI 兼容 /embeddings 的请求响应形状。
type embedRequest struct {
	Model string   `json:"model"`
	Input []string `json:"input"`
}

type embedResponse struct {
	Data []struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
}

// EmbedBatch 批量取向量：返回与 texts 等长同序的向量切片。
//
// 校验链（任一不过 = 永久错误，死信不重试）：
//   - data 长度 == 输入长度且 index 顺序对应（乱序/缺条 = 非法响应）；
//   - 每条向量维度 == 锁定指纹（首次调用锁定）。
//
// 非法响应分两类：网络/429/5xx = 瞬时（embedding_unavailable，退避）；
// 2xx 但形状不对 / 其它 4xx = 永久。
func (e *Embedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if e == nil {
		return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true, Cause: fmt.Errorf("embedding 客户端没有装配")}
	}
	if len(texts) == 0 {
		return nil, nil
	}
	if len(texts) > e.cfg.BatchSize {
		return nil, &EmbedError{Class: EmbedErrOverLimit, Permanent: true,
			Cause: fmt.Errorf("一次请求 %d 条超过批次上限 %d（调用方必须先分批）", len(texts), e.cfg.BatchSize)}
	}
	payload, err := json.Marshal(embedRequest{Model: e.cfg.Model, Input: texts})
	if err != nil {
		return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true, Cause: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(e.cfg.BaseURL, "/")+"/embeddings", bytes.NewReader(payload))
	if err != nil {
		return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true, Cause: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if e.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.cfg.APIKey)
	}
	resp, err := e.hc.Do(req)
	if err != nil {
		return nil, &EmbedError{Class: EmbedErrUnavailable, Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, &EmbedError{Class: EmbedErrUnavailable, Cause: err}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp.StatusCode == 429 || resp.StatusCode >= 500 {
			return nil, &EmbedError{Class: EmbedErrUnavailable,
				Cause: fmt.Errorf("embeddings http %d", resp.StatusCode)}
		}
		return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true,
			Cause: fmt.Errorf("embeddings http %d", resp.StatusCode)}
	}
	var parsed embedResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true, Cause: err}
	}
	if len(parsed.Data) != len(texts) {
		return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true,
			Cause: fmt.Errorf("embeddings 返回 %d 条，输入 %d 条", len(parsed.Data), len(texts))}
	}
	out := make([][]float32, len(texts))
	for i, d := range parsed.Data {
		if d.Index != i {
			return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true,
				Cause: fmt.Errorf("embeddings data[%d].index=%d 与顺序不符", i, d.Index)}
		}
		if len(d.Embedding) == 0 {
			return nil, &EmbedError{Class: EmbedErrBadResponse, Permanent: true,
				Cause: fmt.Errorf("embeddings data[%d] 空向量", i)}
		}
		if err := e.lockDim(len(d.Embedding)); err != nil {
			return nil, err
		}
		out[i] = d.Embedding
	}
	return out, nil
}

// ProbeDim 启动预检：打一次最小真实调用，锁定维度指纹并返回。
//
// **每次都是真实请求**，不用已锁指纹短路——预检的价值就在「服务真的在、维度真的对」。
// 调用失败原样上抛，不静默降级。
func (e *Embedder) ProbeDim(ctx context.Context) (int, error) {
	vecs, err := e.EmbedBatch(ctx, []string{"维度探针"})
	if err != nil {
		return 0, err
	}
	if len(vecs) != 1 || len(vecs[0]) == 0 {
		return 0, &EmbedError{Class: EmbedErrBadResponse, Permanent: true,
			Cause: fmt.Errorf("维度探针返回 %d 条向量", len(vecs))}
	}
	return len(vecs[0]), nil
}
