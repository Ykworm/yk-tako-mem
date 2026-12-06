package memory

import (
	"crypto/rand"

	"github.com/oklog/ulid/v2"
	"gorm.io/gorm"
)

// Service 是记忆内核在本包里的落点（M1：还不挪目录）。
//
// db / cfg 是它自己的。deps 是向 runengine 要的口（身份、模型、runlog、租户设置、文件）。
// 队列和消费者在 newMemoryConsumer 里挂上：叫醒之后的认领和抽取都走这份服务。
type Service struct {
	db   *gorm.DB
	cfg  MemoryConfig
	deps Deps

	getModel MemoryModelFunc
	counter  TokenCounter
	queue    memoryQueue
	consumer *memoryConsumer
	wake     MemoryWakeFunc
}

// New 装配一份记忆内核。schema 空 = public。不合法的 schema 直接报错。
func New(db *gorm.DB, cfg MemoryConfig, deps Deps) (*Service, error) {
	if cfg.TenantID == "" {
		cfg.TenantID = "default"
	}
	schemaName, err := schemaOf(db, cfg.Schema)
	if err != nil {
		return nil, err
	}
	cfg.Schema = schemaName
	cfg = applyModeDefaults(cfg)
	s := &Service{db: db, cfg: cfg, deps: deps}
	s.db = bindSchema(db, cfg.Schema)
	return s, nil
}

// Config 返回当前配置的副本。
func (s *Service) Config() MemoryConfig {
	if s == nil {
		return MemoryConfig{}
	}
	return s.cfg
}

// DB 返回这份内核使用的库连接（测试与迁移用）。
func (s *Service) DB() *gorm.DB {
	if s == nil {
		return nil
	}
	return s.db
}

// memoryRowID 生成记忆行的主键：前缀 + ULID。字节格式与 newRowID 相同
// （pgstore.go）。迁移工具继续用 newRowID；记忆写入口用这一份。
func memoryRowID(prefix string) (string, error) {
	id, err := ulid.New(ulid.Now(), rand.Reader)
	if err != nil {
		return "", err
	}
	return prefix + id.String(), nil
}
