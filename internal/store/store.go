// Package store keeps typed JSON records in SQLite: one table per registered type.
package store

import (
	"database/sql"
	"encoding/json"
	"sync"
	"sync/atomic"

	"github.com/knoniewicz/korpus/internal/schema"
	_ "modernc.org/sqlite"
)

type Record struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Data      json.RawMessage `json:"data"`
	Source    string          `json:"source"`
	FetchedAt string          `json:"fetched_at"`
	CreatedAt string          `json:"created_at"`
	UpdatedAt string          `json:"updated_at"`
}

// Written is what subscribers learn after a record commits.
type Written struct {
	Type      string `json:"type"`
	ID        string `json:"id"`
	UpdatedAt string `json:"updated_at"`
}

type Store struct {
	db    *sql.DB
	types atomic.Pointer[map[string]*schema.Schema]

	mu   sync.Mutex
	subs map[chan Written]struct{}
}

func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db, subs: map[chan Written]struct{}{}}
	if err := db.Ping(); err != nil {
		return nil, err
	}
	if err := s.loadTypes(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

// Backup writes a consistent copy of the database to dest, which must not exist.
func (s *Store) Backup(dest string) error {
	_, err := s.db.Exec(`VACUUM INTO ?`, dest)
	return err
}
