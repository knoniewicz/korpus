// Package service exposes the store as the Kor service "korpus".
package service

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/knoniewicz/kor/client"
	"github.com/knoniewicz/kor/messages"
	"github.com/knoniewicz/korpus/internal/store"
)

type WriteIn struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Data      json.RawMessage `json:"data" jsonschema:"type=object"`
	Source    string          `json:"source,omitempty"`
	FetchedAt string          `json:"fetched_at,omitempty"`
}
type WriteOut struct {
	OK        bool   `json:"ok"`
	ID        string `json:"id"`
	UpdatedAt string `json:"updated_at"`
}
type KeyIn struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}
type GetOut struct {
	Record store.Record `json:"record"`
}
type QueryOut struct {
	Records []store.Record `json:"records"`
	Count   int            `json:"count"`
}
type RegisterIn struct {
	Type   string          `json:"type"`
	Schema json.RawMessage `json:"schema" jsonschema:"type=object"`
}
type TypesOut struct {
	Types []store.TypeInfo `json:"types"`
}
type OKOut struct {
	OK bool `json:"ok"`
}
type empty struct{}

// Serve registers the korpus handlers on c and publishes <type>.written after every commit.
func Serve(ctx context.Context, s *store.Store, c *client.Client) error {
	for _, register := range []func() error{
		func() error {
			return handle(ctx, c, "register", "register (or update) the JSON Schema of a record type; services call this with their own schema", func(in RegisterIn) (OKOut, error) {
				return OKOut{true}, s.Register(in.Type, in.Schema)
			})
		},
		func() error {
			return handle(ctx, c, "write", "upsert a record by (type,id); acks after commit", func(in WriteIn) (WriteOut, error) {
				w, err := s.Write(in.Type, in.ID, in.Data, in.Source, in.FetchedAt)
				return WriteOut{true, w.ID, w.UpdatedAt}, err
			})
		},
		func() error {
			return handle(ctx, c, "get", "fetch one record", func(in KeyIn) (GetOut, error) {
				r, err := s.Get(in.Type, in.ID)
				return GetOut{r}, err
			})
		},
		func() error {
			return handle(ctx, c, "query", "list records of a type", func(q store.Query) (QueryOut, error) {
				r, err := s.Query(q)
				return QueryOut{r, len(r)}, err
			})
		},
		func() error {
			return handle(ctx, c, "types", "list registered types and their schemas", func(empty) (TypesOut, error) {
				return TypesOut{s.Types()}, nil
			})
		},
		func() error {
			return handle(ctx, c, "delete", "delete a record", func(in KeyIn) (OKOut, error) {
				return OKOut{true}, s.Delete(in.Type, in.ID)
			})
		},
	} {
		if err := register(); err != nil {
			return err
		}
	}
	go publishWrites(ctx, s, c)
	return nil
}

func publishWrites(ctx context.Context, s *store.Store, c *client.Client) {
	ch, cancel := s.Subscribe()
	defer cancel()
	desc, _ := messages.PublicationDescriptorFor[store.Written]("a record was committed")
	for {
		select {
		case w := <-ch:
			if err := c.Publish(w.Type+".written", w, desc); err != nil {
				slog.Warn("publish failed", "err", err)
			}
		case <-ctx.Done():
			return
		}
	}
}

// handle registers a typed handler; its descriptor is derived from the In/Out types.
func handle[In, Out any](ctx context.Context, c *client.Client, name, desc string, f func(In) (Out, error)) error {
	d, err := messages.HandlerDescriptorFor[In, Out](desc)
	if err != nil {
		return err
	}
	return c.Handle(ctx, name, d, func(m messages.Message) (any, error) {
		var in In
		if err := m.DecodePayload(&in); err != nil {
			return nil, messages.Errorf(messages.ErrorCodeInvalid, "%v", err)
		}
		out, err := f(in)
		if e, ok := err.(*store.Error); ok {
			code := e.Code
			if code == "unknown_type" {
				code = messages.ErrorCodeNotFound
			}
			return nil, messages.Errorf(code, "%s", e.Msg)
		}
		return out, err
	})
}
