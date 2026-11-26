package store

import (
	"fmt"
	"strings"

	"github.com/knoniewicz/korpus/internal/schema"
)

type Query struct {
	Type    string         `json:"type"`
	Where   map[string]any `json:"where,omitempty"`
	OrderBy string         `json:"order_by,omitempty"`
	Desc    bool           `json:"desc,omitempty"`
	Limit   int            `json:"limit,omitempty"`
	Offset  int            `json:"offset,omitempty"`
	Since   string         `json:"since,omitempty"`
}

var metaCols = map[string]bool{"id": true, "created_at": true, "updated_at": true, "fetched_at": true}

// field is the SQL expression for a top-level data field: the indexed column when the schema has one.
func field(t *schema.Schema, key string) string {
	if t.IsIndexed(key) {
		return fmt.Sprintf("%q", "x_"+key)
	}
	return fmt.Sprintf("json_extract(data,'$.%s')", key)
}

func (s *Store) Query(q Query) ([]Record, error) {
	t, err := s.typ(q.Type)
	if err != nil {
		return nil, err
	}
	var where []string
	var args []any
	for k, v := range q.Where {
		if !schema.ValidField(k) {
			return nil, errf("invalid", "bad where key %q", k)
		}
		switch x := v.(type) {
		case bool:
			if x {
				v = 1
			} else {
				v = 0
			}
		case string, float64:
		default:
			return nil, errf("invalid", "where %q: only string, number and bool values", k)
		}
		where = append(where, field(t, k)+" = ?")
		args = append(args, v)
	}
	if q.Since != "" {
		where = append(where, "updated_at >= ?")
		args = append(args, q.Since)
	}
	sqlq := fmt.Sprintf(`SELECT %s FROM %q`, cols, q.Type)
	if len(where) > 0 {
		sqlq += " WHERE " + strings.Join(where, " AND ")
	}
	order := "updated_at"
	if q.OrderBy != "" {
		if !metaCols[q.OrderBy] && !schema.ValidField(q.OrderBy) {
			return nil, errf("invalid", "bad order_by %q", q.OrderBy)
		}
		order = q.OrderBy
		if !metaCols[order] {
			order = field(t, order)
		}
	}
	dir := "ASC"
	if q.Desc {
		dir = "DESC"
	}
	limit := min(max(q.Limit, 0), 1000)
	if limit == 0 {
		limit = 100
	}
	sqlq += fmt.Sprintf(" ORDER BY %s %s, id %s LIMIT %d OFFSET %d", order, dir, dir, limit, max(q.Offset, 0))
	rows, err := s.db.Query(sqlq, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Record{}
	for rows.Next() {
		rec, err := scan(q.Type, rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}
