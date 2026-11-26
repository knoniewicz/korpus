// Package schema compiles and applies the JSON Schemas that services register for their record types.
package schema

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var (
	nameRe  = regexp.MustCompile(`^[a-z][a-z0-9_.-]*$`)
	fieldRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// ValidField reports whether s is safe to use as a top-level JSON field name in SQL expressions.
func ValidField(s string) bool { return fieldRe.MatchString(s) }

// Schema is a compiled record schema. A schema may list top-level fields under "x-index"
// to ask for indexed columns.
type Schema struct {
	Name    string
	Raw     json.RawMessage
	Indexed []string

	compiled *jsonschema.Schema
}

func Compile(name string, raw json.RawMessage) (*Schema, error) {
	if !nameRe.MatchString(name) {
		return nil, fmt.Errorf("bad type name %q", name)
	}
	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(string(raw)))
	if err != nil {
		return nil, fmt.Errorf("schema is not valid JSON: %w", err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource(name+".json", doc); err != nil {
		return nil, err
	}
	compiled, err := c.Compile(name + ".json")
	if err != nil {
		return nil, err
	}
	var meta struct {
		Index []string `json:"x-index"`
	}
	_ = json.Unmarshal(raw, &meta)
	for _, f := range meta.Index {
		if !fieldRe.MatchString(f) {
			return nil, fmt.Errorf("bad x-index field %q", f)
		}
	}
	return &Schema{Name: name, Raw: raw, Indexed: meta.Index, compiled: compiled}, nil
}

func (s *Schema) IsIndexed(field string) bool {
	for _, f := range s.Indexed {
		if f == field {
			return true
		}
	}
	return false
}

// Validate checks that data is a JSON object matching the schema.
func (s *Schema) Validate(data json.RawMessage) error {
	v, err := jsonschema.UnmarshalJSON(strings.NewReader(string(data)))
	if err != nil {
		return fmt.Errorf("data is not valid JSON: %w", err)
	}
	if _, ok := v.(map[string]any); !ok {
		return fmt.Errorf("data must be an object")
	}
	return s.compiled.Validate(v)
}
