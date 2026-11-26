package service_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/knoniewicz/kor/client"
	"github.com/knoniewicz/kor/messages"
	"github.com/knoniewicz/kor/server"
	"github.com/knoniewicz/korpus/internal/service"
	"github.com/knoniewicz/korpus/internal/store"
	"github.com/knoniewicz/korpus/internal/store/storetest"
)

func startDaemon(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.NewServer()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go srv.HandleCon(conn)
		}
	}()
	t.Cleanup(func() { l.Close() })
	return l.Addr().String()
}

func TestEndToEnd(t *testing.T) {
	s := storetest.New(t)
	addr := startDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	kc, err := client.Dial(addr, "korpus")
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	if err := service.Serve(ctx, s, kc); err != nil {
		t.Fatal(err)
	}
	c, err := client.Dial(addr, "caller")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	got := make(chan store.Written, 1)
	if err := c.Subscribe(ctx, "korpus.job.rating.written", func(m messages.Message) {
		var w store.Written
		if m.DecodePayload(&w) == nil {
			got <- w
		}
	}); err != nil {
		t.Fatal(err)
	}

	res, err := c.Call(ctx, "korpus.write", map[string]any{"type": "job.rating", "id": "r1", "data": map[string]any{"listing_id": "L1", "rating": 1}})
	if err != nil {
		t.Fatal(err)
	}
	var wo service.WriteOut
	if res.DecodePayload(&wo); !wo.OK || wo.ID != "r1" || wo.UpdatedAt == "" {
		t.Fatalf("write out: %+v", wo)
	}
	select {
	case w := <-got:
		if w.Type != "job.rating" || w.ID != "r1" {
			t.Fatalf("publication: %+v", w)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no publication")
	}

	res, err = c.Call(ctx, "korpus.get", map[string]any{"type": "job.rating", "id": "r1"})
	var g service.GetOut
	if err != nil || res.DecodePayload(&g) != nil || g.Record.ID != "r1" {
		t.Fatalf("get: %v %+v", err, g)
	}
	if _, err = c.Call(ctx, "korpus.get", map[string]any{"type": "job.rating", "id": "zz"}); err == nil || !strings.Contains(err.Error(), "not_found") {
		t.Fatalf("want not_found, got %v", err)
	}
	if _, err = c.Call(ctx, "korpus.write", map[string]any{"type": "job.rating", "id": "r2", "data": map[string]any{"rating": 3}}); err == nil || !strings.Contains(err.Error(), "invalid") {
		t.Fatalf("want invalid, got %v", err)
	}
	res, err = c.Call(ctx, "korpus.query", map[string]any{"type": "job.rating", "where": map[string]any{"rating": 1}})
	var q service.QueryOut
	if err != nil || res.DecodePayload(&q) != nil || q.Count != 1 {
		t.Fatalf("query: %v %+v", err, q)
	}
	if _, err = c.Call(ctx, "korpus.delete", map[string]any{"type": "job.rating", "id": "r1"}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Get("job.rating", "r1"); err == nil {
		t.Fatal("record still there after delete")
	}
}

func TestServiceRegistersItsOwnSchema(t *testing.T) {
	s := storetest.New(t)
	addr := startDaemon(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	kc, err := client.Dial(addr, "korpus")
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	if err := service.Serve(ctx, s, kc); err != nil {
		t.Fatal(err)
	}
	c, err := client.Dial(addr, "weather")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	write := map[string]any{"type": "weather.day", "id": "d1", "data": map[string]any{"temp": 12.5}}
	if _, err := c.Call(ctx, "korpus.write", write); err == nil || !strings.Contains(err.Error(), "not_found") {
		t.Fatalf("unregistered type must be rejected: %v", err)
	}
	schema := map[string]any{"type": "object", "required": []string{"temp"}, "properties": map[string]any{"temp": map[string]any{"type": "number"}}}
	if _, err := c.Call(ctx, "korpus.register", map[string]any{"type": "weather.day", "schema": schema}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Call(ctx, "korpus.write", write); err != nil {
		t.Fatalf("write after register: %v", err)
	}
	res, err := c.Call(ctx, "korpus.types", map[string]any{})
	var to service.TypesOut
	if err != nil || res.DecodePayload(&to) != nil || len(to.Types) != 2 {
		t.Fatalf("types: %v %+v", err, to)
	}
}
