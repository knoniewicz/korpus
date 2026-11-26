// Package storetest builds throwaway stores for tests.
package storetest

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/knoniewicz/korpus/internal/store"
)

const RatingSchema = `{
  "type": "object",
  "required": ["listing_id", "rating"],
  "properties": {
    "listing_id": {"type": "string"},
    "rating": {"type": "integer", "enum": [-1, 1]}
  },
  "x-index": ["listing_id"]
}`

// New opens a temp store with a "job.rating" type registered.
func New(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(filepath.Join(t.TempDir(), "k.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("job.rating", json.RawMessage(RatingSchema)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func Rating(id string, r int) json.RawMessage {
	b, _ := json.Marshal(map[string]any{"listing_id": id, "rating": r})
	return b
}
