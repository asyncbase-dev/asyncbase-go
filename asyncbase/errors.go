package asyncbase

import "fmt"

// Error is the canonical error type returned by every Client method when the
// API responds with a non-2xx status. The Code field matches the ErrorCode
// enum in the AsyncBase OpenAPI spec (e.g. QUEUE_NOT_FOUND, AUTH_INVALID,
// PAYLOAD_TOO_LARGE, RATE_LIMITED).
type Error struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	Docs       string `json:"docs,omitempty"`
	Status     int    `json:"-"`
	RequestID  string `json:"-"`
}

func (e *Error) Error() string {
	if e.Docs != "" {
		return fmt.Sprintf("asyncbase: %s: %s (docs: %s)", e.Code, e.Message, e.Docs)
	}
	return fmt.Sprintf("asyncbase: %s: %s", e.Code, e.Message)
}

// IsCode reports whether err is an *Error with the given code.
func IsCode(err error, code string) bool {
	e, ok := err.(*Error)
	return ok && e.Code == code
}
