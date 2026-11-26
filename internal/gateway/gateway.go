// Package gateway is the HTTP/SSE front for browsers and non-Kor services.
package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/knoniewicz/korpus/internal/service"
	"github.com/knoniewicz/korpus/internal/store"
)

func New(s *store.Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /v1/types", func(w http.ResponseWriter, r *http.Request) {
		reply(w, service.TypesOut{Types: s.Types()}, nil)
	})
	mux.HandleFunc("PUT /v1/types/{type}", func(w http.ResponseWriter, r *http.Request) {
		schema, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			reply(w, nil, &store.Error{Code: "invalid", Msg: "bad body: " + err.Error()})
			return
		}
		reply(w, service.OKOut{OK: true}, s.Register(r.PathValue("type"), schema))
	})
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) { events(s, w, r) })
	mux.HandleFunc("POST /v1/{type}/{id...}", func(w http.ResponseWriter, r *http.Request) {
		var in service.WriteIn
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&in); err != nil {
			reply(w, nil, &store.Error{Code: "invalid", Msg: "bad JSON body: " + err.Error()})
			return
		}
		wr, err := s.Write(r.PathValue("type"), r.PathValue("id"), in.Data, in.Source, in.FetchedAt)
		reply(w, service.WriteOut{OK: true, ID: wr.ID, UpdatedAt: wr.UpdatedAt}, err)
	})
	mux.HandleFunc("GET /v1/{type}/{id...}", func(w http.ResponseWriter, r *http.Request) {
		rec, err := s.Get(r.PathValue("type"), r.PathValue("id"))
		reply(w, service.GetOut{Record: rec}, err)
	})
	mux.HandleFunc("GET /v1/{type}", func(w http.ResponseWriter, r *http.Request) {
		recs, err := s.Query(queryFromURL(r))
		reply(w, service.QueryOut{Records: recs, Count: len(recs)}, err)
	})
	return mux
}

// queryFromURL maps ?order_by=&desc=&limit=&offset=&since= to the query and treats every other parameter as an equality filter.
func queryFromURL(r *http.Request) store.Query {
	v := r.URL.Query()
	q := store.Query{Type: r.PathValue("type"), OrderBy: v.Get("order_by"), Since: v.Get("since"), Where: map[string]any{}}
	q.Desc, _ = strconv.ParseBool(v.Get("desc"))
	q.Limit, _ = strconv.Atoi(v.Get("limit"))
	q.Offset, _ = strconv.Atoi(v.Get("offset"))
	for k, vals := range v {
		switch k {
		case "order_by", "since", "desc", "limit", "offset":
			continue
		}
		q.Where[k] = literal(vals[0])
	}
	return q
}

// events streams <type>.written as server-sent events.
func events(s *store.Store, w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "no streaming", 500)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	fl.Flush()
	ch, cancel := s.Subscribe()
	defer cancel()
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case e := <-ch:
			b, _ := json.Marshal(e)
			fmt.Fprintf(w, "event: %s.written\ndata: %s\n\n", e.Type, b)
		case <-tick.C:
			fmt.Fprint(w, ": keepalive\n\n")
		case <-r.Context().Done():
			return
		}
		fl.Flush()
	}
}

func literal(s string) any {
	if s == "true" || s == "false" {
		return s == "true"
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f
	}
	return s
}

var statusFor = map[string]int{"not_found": 404, "unknown_type": 404, "invalid": 400}

func reply(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		code := 500
		var e *store.Error
		if errors.As(err, &e) {
			code = statusFor[e.Code]
		}
		w.WriteHeader(code)
		v = map[string]string{"error": err.Error()}
	}
	json.NewEncoder(w).Encode(v)
}
