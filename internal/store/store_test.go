package store_test

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/knoniewicz/korpus/internal/store"
	"github.com/knoniewicz/korpus/internal/store/storetest"
)

func code(err error) string {
	var e *store.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func TestUpsertIsIdempotent(t *testing.T) {
	s := storetest.New(t)
	if _, err := s.Write("job.rating", "a", storetest.Rating("L1", 1), "x", ""); err != nil {
		t.Fatal(err)
	}
	first, _ := s.Get("job.rating", "a")
	time.Sleep(5 * time.Millisecond)
	if _, err := s.Write("job.rating", "a", storetest.Rating("L1", -1), "x", ""); err != nil {
		t.Fatal(err)
	}
	recs, _ := s.Query(store.Query{Type: "job.rating"})
	if len(recs) != 1 {
		t.Fatalf("want 1 record, got %d", len(recs))
	}
	if recs[0].CreatedAt != first.CreatedAt || recs[0].UpdatedAt == first.UpdatedAt {
		t.Fatalf("created_at must stay, updated_at must move: %+v vs %+v", first, recs[0])
	}
	if string(recs[0].Data) != string(storetest.Rating("L1", -1)) {
		t.Fatalf("data not replaced: %s", recs[0].Data)
	}
}

func TestValidation(t *testing.T) {
	s := storetest.New(t)
	if _, err := s.Write("nope", "a", storetest.Rating("L", 1), "", ""); code(err) != "unknown_type" {
		t.Fatalf("unknown type: %v", err)
	}
	if _, err := s.Write("job.rating", "a", storetest.Rating("L", 5), "", ""); code(err) != "invalid" {
		t.Fatalf("bad rating: %v", err)
	}
	if _, err := s.Write("job.rating", "a", json.RawMessage(`[1]`), "", ""); code(err) != "invalid" {
		t.Fatalf("non-object: %v", err)
	}
	if _, err := s.Get("job.rating", "missing"); code(err) != "not_found" {
		t.Fatalf("not found: %v", err)
	}
}

func TestQuery(t *testing.T) {
	s := storetest.New(t)
	for i, l := range []string{"c", "a", "b"} {
		if _, err := s.Write("job.rating", "id"+l, storetest.Rating(l, 1-2*(i%2)), "", ""); err != nil {
			t.Fatal(err)
		}
	}
	ids := func(q store.Query) (out string) {
		q.Type = "job.rating"
		recs, err := s.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			out += r.ID + ","
		}
		return
	}
	if got := ids(store.Query{Where: map[string]any{"rating": float64(-1)}}); got != "ida," {
		t.Fatalf("where number: %q", got)
	}
	if got := ids(store.Query{Where: map[string]any{"listing_id": "b"}}); got != "idb," {
		t.Fatalf("where indexed: %q", got)
	}
	if got := ids(store.Query{OrderBy: "listing_id", Desc: true}); got != "idc,idb,ida," {
		t.Fatalf("order: %q", got)
	}
	if got := ids(store.Query{OrderBy: "listing_id", Limit: 1, Offset: 1}); got != "idb," {
		t.Fatalf("limit/offset: %q", got)
	}
	if got := ids(store.Query{Since: "9999"}); got != "" {
		t.Fatalf("since: %q", got)
	}
	if _, err := s.Query(store.Query{Type: "job.rating", Where: map[string]any{"x') OR 1=1 --": 1}}); code(err) != "invalid" {
		t.Fatalf("injection key accepted: %v", err)
	}
}

func TestRegister(t *testing.T) {
	s := storetest.New(t)
	if err := s.Register("job.rating", json.RawMessage(storetest.RatingSchema)); err != nil {
		t.Fatalf("registering the same schema twice must be a no-op: %v", err)
	}
	if err := s.Register("Bad Name", json.RawMessage(`{}`)); code(err) != "invalid" {
		t.Fatalf("bad type name: %v", err)
	}
	if err := s.Register("broken", json.RawMessage(`{"type": 5}`)); code(err) != "invalid" {
		t.Fatalf("bad schema: %v", err)
	}
	if _, err := s.Write("broken", "a", json.RawMessage(`{}`), "", ""); code(err) != "unknown_type" {
		t.Fatalf("failed registration must not create the type: %v", err)
	}
	// a service evolving its schema: a new indexed field must not break existing rows
	if _, err := s.Write("job.rating", "a", storetest.Rating("L1", 1), "", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Register("job.rating", json.RawMessage(`{"type":"object","x-index":["listing_id","rating"]}`)); err != nil {
		t.Fatal(err)
	}
	recs, err := s.Query(store.Query{Type: "job.rating", Where: map[string]any{"rating": float64(1)}})
	if err != nil || len(recs) != 1 {
		t.Fatalf("query on new index: %v %d", err, len(recs))
	}
}

func TestSchemasSurviveRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "k.db")
	s, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register("job.rating", json.RawMessage(storetest.RatingSchema)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write("job.rating", "a", storetest.Rating("L1", 1), "", ""); err != nil {
		t.Fatal(err)
	}
	s.Close()

	s, err = store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Write("job.rating", "b", storetest.Rating("L2", 5), "", ""); code(err) != "invalid" {
		t.Fatalf("reloaded schema must still validate: %v", err)
	}
	if _, err := s.Get("job.rating", "a"); err != nil {
		t.Fatal(err)
	}
}

func TestBackupRestores(t *testing.T) {
	s := storetest.New(t)
	if _, err := s.Write("job.rating", "a", storetest.Rating("L1", 1), "", ""); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "b.db")
	if err := s.Backup(dest); err != nil {
		t.Fatal(err)
	}
	b, err := store.Open(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := b.Get("job.rating", "a"); err != nil {
		t.Fatalf("record missing in backup: %v", err)
	}
}
