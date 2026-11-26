package schema_test

import (
	"encoding/json"
	"testing"

	"github.com/knoniewicz/korpus/internal/schema"
)

const rating = `{"type":"object","required":["listing_id","rating"],` +
	`"properties":{"listing_id":{"type":"string"},"rating":{"type":"integer","minimum":-1,"maximum":1}},` +
	`"x-index":["listing_id"]}`

func TestCompile(t *testing.T) {
	for _, tc := range []struct {
		name, typ, raw string
		ok             bool
	}{
		{"valid", "job.rating", rating, true},
		{"no x-index", "job.rating", `{"type":"object"}`, true},
		{"uppercase type name", "Job", `{"type":"object"}`, false},
		{"type name with space", "job rating", `{"type":"object"}`, false},
		{"not json", "job.rating", `{"type":`, false},
		{"bad schema keyword value", "job.rating", `{"type":"nope"}`, false},
		{"x-index field with sql", "job.rating", `{"type":"object","x-index":["a); drop table x;--"]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := schema.Compile(tc.typ, json.RawMessage(tc.raw))
			if (err == nil) != tc.ok {
				t.Fatalf("Compile(%q) err=%v, want ok=%v", tc.typ, err, tc.ok)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	s, err := schema.Compile("job.rating", json.RawMessage(rating))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, data string
		ok         bool
	}{
		{"valid", `{"listing_id":"L1","rating":1}`, true},
		{"missing field", `{"listing_id":"L1"}`, false},
		{"out of range", `{"listing_id":"L1","rating":5}`, false},
		{"wrong type", `{"listing_id":1,"rating":1}`, false},
		{"array, not object", `[{"listing_id":"L1","rating":1}]`, false},
		{"not json", `{"listing_id":`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := s.Validate(json.RawMessage(tc.data))
			if (err == nil) != tc.ok {
				t.Fatalf("Validate(%s) err=%v, want ok=%v", tc.data, err, tc.ok)
			}
		})
	}
}

func TestIndexed(t *testing.T) {
	s, err := schema.Compile("job.rating", json.RawMessage(rating))
	if err != nil {
		t.Fatal(err)
	}
	if !s.IsIndexed("listing_id") || s.IsIndexed("rating") {
		t.Fatalf("Indexed = %v, want [listing_id]", s.Indexed)
	}
	if !schema.ValidField("listing_id") || schema.ValidField("a.b") || schema.ValidField("1a") {
		t.Fatal("ValidField accepts or rejects the wrong names")
	}
}
