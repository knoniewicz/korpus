package store

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/knoniewicz/korpus/internal/schema"
)

type TypeInfo struct {
	Name   string          `json:"name"`
	Schema json.RawMessage `json:"schema"`
}

// Register stores the schema for a record type and creates (or extends) its table.
// Services call it with their own schema when they start; registering the same schema again is a no-op.
func (s *Store) Register(name string, raw json.RawMessage) error {
	sch, err := schema.Compile(name, raw)
	if err != nil {
		return errf("invalid", "%v", err)
	}
	if err := s.ensureTable(sch); err != nil {
		return err
	}
	if _, err := s.db.Exec(`INSERT INTO _types (name, schema, updated_at) VALUES (?,?,?)
		ON CONFLICT(name) DO UPDATE SET schema=excluded.schema, updated_at=excluded.updated_at`, name, string(raw), now()); err != nil {
		return err
	}
	next := s.copyTypes()
	next[name] = sch
	s.types.Store(&next)
	return nil
}

func (s *Store) Types() []TypeInfo {
	out := []TypeInfo{}
	for _, t := range *s.types.Load() {
		out = append(out, TypeInfo{t.Name, t.Raw})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Store) typ(name string) (*schema.Schema, error) {
	t := (*s.types.Load())[name]
	if t == nil {
		return nil, errf("unknown_type", "no schema registered for type %q", name)
	}
	return t, nil
}

func (s *Store) copyTypes() map[string]*schema.Schema {
	next := map[string]*schema.Schema{}
	for k, v := range *s.types.Load() {
		next[k] = v
	}
	return next
}

// loadTypes restores the registered schemas from the database at startup.
func (s *Store) loadTypes() error {
	if _, err := s.db.Exec(`CREATE TABLE IF NOT EXISTS _types (name TEXT PRIMARY KEY, schema TEXT NOT NULL, updated_at TEXT NOT NULL)`); err != nil {
		return err
	}
	rows, err := s.db.Query(`SELECT name, schema FROM _types`)
	if err != nil {
		return err
	}
	defer rows.Close()
	types := map[string]*schema.Schema{}
	for rows.Next() {
		var name, raw string
		if err := rows.Scan(&name, &raw); err != nil {
			return err
		}
		sch, err := schema.Compile(name, json.RawMessage(raw))
		if err != nil {
			return fmt.Errorf("stored schema %s: %w", name, err)
		}
		types[name] = sch
	}
	s.types.Store(&types)
	return rows.Err()
}

func (s *Store) ensureTable(sch *schema.Schema) error {
	t := sch.Name
	stmts := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %q (id TEXT PRIMARY KEY, data TEXT NOT NULL CHECK(json_valid(data)),
			source TEXT NOT NULL DEFAULT '', fetched_at TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`, t),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %q ON %q(updated_at)`, "ix_"+t+"_updated_at", t),
	}
	for _, f := range sch.Indexed {
		var n int
		if err := s.db.QueryRow(`SELECT count(*) FROM pragma_table_xinfo(?) WHERE name=?`, t, "x_"+f).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			stmts = append(stmts, fmt.Sprintf(`ALTER TABLE %q ADD COLUMN %q GENERATED ALWAYS AS (json_extract(data,'$.%s')) VIRTUAL`, t, "x_"+f, f))
		}
		stmts = append(stmts, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %q ON %q(%q)`, "ix_"+t+"_"+f, t, "x_"+f))
	}
	for _, q := range stmts {
		if _, err := s.db.Exec(q); err != nil {
			return err
		}
	}
	return nil
}
