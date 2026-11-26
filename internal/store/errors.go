package store

import "fmt"

// Error carries a stable code (invalid, unknown_type, not_found) that Kor and HTTP map to their own error forms.
type Error struct{ Code, Msg string }

func (e *Error) Error() string { return e.Code + ": " + e.Msg }

func errf(code, format string, args ...any) error {
	return &Error{code, fmt.Sprintf(format, args...)}
}
