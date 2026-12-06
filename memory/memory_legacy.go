package memory

import (
	"fmt"

	"gorm.io/gorm"
)

// ExpandLegacy 在 AutoMigrate 之前铺开可空新列并丢掉旧的正文去重索引。
// 表还不存在时直接返回（全新库由 MigrateModels 建表）。
func ExpandLegacy(db *gorm.DB, schemaName string) error {
	if db == nil {
		return nil
	}
	if schemaName != "" {
		name, err := NormalizeSchema(schemaName)
		if err != nil {
			return err
		}
		schemaName = name
	}
	q := func(sql string) string { return qualifyMemorySQL(sql, schemaName) }
	qual := func(name string) string {
		if schemaName == "" {
			return name
		}
		return schemaName + "." + name
	}
	for _, idx := range []string{
		"memory_items_dedup",
		"idx_memory_items_memory_items_dedup",
		"memory_items_episode_once",
		"idx_memory_items_memory_items_episode_once",
	} {
		_ = db.Exec(`DROP INDEX IF EXISTS ` + qual(idx)).Error
	}
	for _, tbl := range []string{"memory_items", "memory_jobs"} {
		var reg string
		if err := db.Raw(`SELECT COALESCE(to_regclass(?)::text, '')`, qual(tbl)).Scan(&reg).Error; err != nil {
			return err
		}
		if reg == "" {
			return nil
		}
	}
	for _, ddl := range []string{
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS layer text`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS scope text`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS state text`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS source text`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS quote text`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS superseded_by text`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS conflict_with text`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS left_active_at timestamptz`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS removed_at timestamptz`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS valid_from timestamptz`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS expires_at timestamptz`,
		`ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS updated_at timestamptz`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS kind text`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS target_layer text`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS quote text`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS source_seq bigint`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS trace_parent text`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS claim_epoch bigint`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS batch_id text`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS batch_payload text`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS batch_committed_at timestamptz`,
		`ALTER TABLE memory_jobs ADD COLUMN IF NOT EXISTS dedup_key text`,
	} {
		if err := db.Exec(q(ddl)).Error; err != nil {
			return fmt.Errorf("升级预置 %s: %w", ddl, err)
		}
	}
	for _, ddl := range []string{
		`UPDATE memory_items SET layer = 'recall' WHERE layer IS NULL`,
		`UPDATE memory_items SET scope = 'user' WHERE scope IS NULL`,
		`UPDATE memory_items SET state = 'active' WHERE state IS NULL`,
		`UPDATE memory_items SET source = 'extracted' WHERE source IS NULL`,
		`UPDATE memory_items SET quote = '' WHERE quote IS NULL`,
		`UPDATE memory_items SET updated_at = created_at WHERE updated_at IS NULL`,
		`UPDATE memory_jobs SET kind = 'postrun' WHERE kind IS NULL`,
		`UPDATE memory_jobs SET quote = '' WHERE quote IS NULL`,
		`UPDATE memory_jobs SET source_seq = 0 WHERE source_seq IS NULL`,
		`UPDATE memory_jobs SET trace_parent = '' WHERE trace_parent IS NULL`,
		`UPDATE memory_jobs SET claim_epoch = 0 WHERE claim_epoch IS NULL`,
		`UPDATE memory_jobs SET batch_id = '' WHERE batch_id IS NULL`,
		`UPDATE memory_jobs SET batch_payload = '' WHERE batch_payload IS NULL`,
	} {
		if err := db.Exec(q(ddl)).Error; err != nil {
			return fmt.Errorf("升级回填 %s: %w", ddl, err)
		}
	}
	return nil
}

// AlignColumns 给存量列补 DEFAULT ”，并把 memory_items.updated_at 收紧成 NOT NULL。
// schemaName 空时用 current_schema()，不要用它去对 tm_probe 这种非当前 schema。
func AlignColumns(db *gorm.DB, schemaName string) error {
	if db == nil {
		return nil
	}
	if schemaName != "" {
		name, err := NormalizeSchema(schemaName)
		if err != nil {
			return err
		}
		schemaName = name
	}
	q := func(sql string) string { return qualifyMemorySQL(sql, schemaName) }
	qual := func(name string) string {
		if schemaName == "" {
			return name
		}
		return schemaName + "." + name
	}
	specs := []struct {
		table string
		cols  []string
	}{
		{"memory_items", []string{"user_id", "workspace", "quote", "source_session_id", "source_run_id"}},
		{"memory_jobs", []string{
			"session_id", "tenant_id", "user_id", "workspace", "quote",
			"trace_parent", "batch_id", "batch_payload", "last_error",
		}},
	}
	type columnFact struct {
		ColumnName    string
		ColumnDefault *string
	}
	for _, spec := range specs {
		var facts []columnFact
		query := `SELECT column_name, column_default FROM information_schema.columns
			  WHERE table_schema = current_schema() AND table_name = ?`
		args := []any{spec.table}
		if schemaName != "" {
			query = `SELECT column_name, column_default FROM information_schema.columns
			  WHERE table_schema = ? AND table_name = ?`
			args = []any{schemaName, spec.table}
		}
		if err := db.Raw(query, args...).Scan(&facts).Error; err != nil {
			return fmt.Errorf("读 %s 列定义: %w", spec.table, err)
		}
		if len(facts) == 0 {
			continue
		}
		have := make(map[string]columnFact, len(facts))
		for _, f := range facts {
			have[f.ColumnName] = f
		}
		for _, col := range spec.cols {
			f, ok := have[col]
			if !ok || f.ColumnDefault != nil {
				continue
			}
			if err := db.Exec(fmt.Sprintf(
				`ALTER TABLE %s ALTER COLUMN %s SET DEFAULT ''`, qual(spec.table), col)).Error; err != nil {
				return fmt.Errorf("补齐默认值 %s.%s: %w", spec.table, col, err)
			}
		}
	}
	var nullable bool
	nullQuery := `SELECT is_nullable = 'YES' FROM information_schema.columns
		  WHERE table_schema = current_schema() AND table_name = 'memory_items' AND column_name = 'updated_at'`
	nullArgs := []any{}
	if schemaName != "" {
		nullQuery = `SELECT is_nullable = 'YES' FROM information_schema.columns
		  WHERE table_schema = ? AND table_name = 'memory_items' AND column_name = 'updated_at'`
		nullArgs = []any{schemaName}
	}
	if err := db.Raw(nullQuery, nullArgs...).Scan(&nullable).Error; err != nil {
		return fmt.Errorf("读 memory_items.updated_at 可空性: %w", err)
	}
	if nullable {
		if err := db.Exec(q(`UPDATE memory_items SET updated_at = created_at WHERE updated_at IS NULL`)).Error; err != nil {
			return fmt.Errorf("回填 memory_items.updated_at: %w", err)
		}
		if err := db.Exec(q(`ALTER TABLE memory_items ALTER COLUMN updated_at SET NOT NULL`)).Error; err != nil {
			return fmt.Errorf("收紧 memory_items.updated_at: %w", err)
		}
	}
	return nil
}
