package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

const cols = `id,data,source,fetched_at,created_at,updated_at`

func now() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000Z") }

// Write upserts a record by (type, id) after validating data against the type's schema.
func (s *Store) Write(typ, id string, data json.RawMessage, source, fetchedAt string) (Written, error) {
	t, err := s.typ(typ)
	if err != nil {
		return Written{}, err
	}
	if id == "" {
		return Written{}, errf("invalid", "id is required")
	}
	if err := t.Validate(data); err != nil {
		return Written{}, errf("invalid", "%v", err)
	}
	ts := now()
	if fetchedAt == "" {
		fetchedAt = ts
	}
	_, err = s.db.Exec(fmt.Sprintf(`INSERT INTO %q (id,data,source,fetched_at,created_at,updated_at) VALUES (?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET data=excluded.data, source=excluded.source,
		fetched_at=excluded.fetched_at, updated_at=excluded.updated_at`, typ), id, string(data), source, fetchedAt, ts, ts)
	if err != nil {
		return Written{}, err
	}
	w := Written{typ, id, ts}
	s.broadcast(w)
	return w, nil
}

func (s *Store) Get(typ, id string) (Record, error) {
	if _, err := s.typ(typ); err != nil {
		return Record{}, err
	}
	rec, err := scan(typ, s.db.QueryRow(fmt.Sprintf(`SELECT %s FROM %q WHERE id=?`, cols, typ), id))
	if err == sql.ErrNoRows {
		return Record{}, errf("not_found", "%s/%s not found", typ, id)
	}
	return rec, err
}

func (s *Store) Delete(typ, id string) error {
	if _, err := s.typ(typ); err != nil {
		return err
	}
	_, err := s.db.Exec(fmt.Sprintf(`DELETE FROM %q WHERE id=?`, typ), id)
	return err
}

func scan(typ string, r interface{ Scan(...any) error }) (Record, error) {
	rec := Record{Type: typ}
	var data string
	err := r.Scan(&rec.ID, &data, &rec.Source, &rec.FetchedAt, &rec.CreatedAt, &rec.UpdatedAt)
	rec.Data = json.RawMessage(data)
	return rec, err
}
