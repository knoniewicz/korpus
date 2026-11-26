package gateway_test

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/knoniewicz/korpus/internal/gateway"
	"github.com/knoniewicz/korpus/internal/service"
	"github.com/knoniewicz/korpus/internal/store/storetest"
)

func TestReads(t *testing.T) {
	s := storetest.New(t)
	s.Write("job.rating", "a", storetest.Rating("L1", 1), "", "")
	h := gateway.New(s)
	for path, want := range map[string]int{"/healthz": 200, "/v1/types": 200, "/v1/job.rating?rating=1": 200, "/v1/job.rating/a": 200, "/v1/job.rating/zz": 404, "/v1/nope": 404} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != want {
			t.Errorf("%s: %d want %d (%s)", path, rec.Code, want, rec.Body)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/job.rating?rating=1", nil))
	var q service.QueryOut
	json.Unmarshal(rec.Body.Bytes(), &q)
	if q.Count != 1 {
		t.Fatalf("gateway query: %s", rec.Body)
	}
}

func TestWrite(t *testing.T) {
	s := storetest.New(t)
	h := gateway.New(s)
	ch, cancel := s.Subscribe()
	defer cancel()
	send := func(method, path, body string) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
		return rec.Code
	}
	if c := send("POST", "/v1/job.rating/r1", `{"data":{"listing_id":"L1","rating":1},"source":"web"}`); c != 200 {
		t.Fatalf("write: %d", c)
	}
	select {
	case e := <-ch:
		if e.Type != "job.rating" || e.ID != "r1" {
			t.Fatalf("event %+v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("no written event")
	}
	if _, err := s.Get("job.rating", "r1"); err != nil {
		t.Fatal(err)
	}
	for body, want := range map[string]int{`{"data":{"listing_id":"L1","rating":5}}`: 400, `nope`: 400} {
		if c := send("POST", "/v1/job.rating/r2", body); c != want {
			t.Errorf("%s: %d want %d", body, c, want)
		}
	}
	if c := send("POST", "/v1/nope/x", `{"data":{}}`); c != 404 {
		t.Errorf("unknown type: %d", c)
	}
}

func TestRegisterType(t *testing.T) {
	s := storetest.New(t)
	h := gateway.New(s)
	put := func(path, body string) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("PUT", path, strings.NewReader(body)))
		return rec.Code
	}
	if c := put("/v1/types/note", `{"type":"object","required":["text"]}`); c != 200 {
		t.Fatalf("register: %d", c)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/note/n1", strings.NewReader(`{"data":{"text":"hi"}}`)))
	if rec.Code != 200 {
		t.Fatalf("write to registered type: %d %s", rec.Code, rec.Body)
	}
	if c := put("/v1/types/note", `not json`); c != 400 {
		t.Fatalf("bad schema: %d", c)
	}
}
