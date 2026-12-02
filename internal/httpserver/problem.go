package httpserver

import (
	"encoding/json"
	"net/http"
)

// Code is a stable, machine-readable error code, returned in the code field of every error
// response (the same names as wallet-ledger-api). Clients branch on these, so a code is never
// renamed or reused for another meaning.
type Code string

// Error codes.
const (
	CodeValidationFailed = Code("VALIDATION_FAILED")
	CodeMalformedRequest = Code("MALFORMED_REQUEST")
	CodeNotFound         = Code("RESOURCE_NOT_FOUND")
	CodeMethodNotAllowed = Code("METHOD_NOT_ALLOWED")
	CodeInternalError    = Code("INTERNAL_ERROR")
)

var codeStatus = map[Code]struct {
	status int
	title  string
}{
	CodeValidationFailed: {http.StatusBadRequest, "Validation failed"},
	CodeMalformedRequest: {http.StatusBadRequest, "Malformed request"},
	CodeNotFound:         {http.StatusNotFound, "Resource not found"},
	CodeMethodNotAllowed: {http.StatusMethodNotAllowed, "Method not allowed"},
	CodeInternalError:    {http.StatusInternalServerError, "Internal error"},
}

// FieldError names one invalid request field (a query parameter) and the rule it breaks. The
// message never quotes the value.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// Problem is an RFC 9457 problem details object with the code and requestId extensions.
type Problem struct {
	Type      string       `json:"type"`
	Title     string       `json:"title"`
	Status    int          `json:"status"`
	Detail    string       `json:"detail"`
	Code      Code         `json:"code"`
	RequestID string       `json:"requestId,omitempty"`
	Errors    []FieldError `json:"errors,omitempty"`
}

// WriteProblem writes an application/problem+json response for code. detail is fixed text chosen
// by the caller: it never contains request input or internal error text.
func WriteProblem(w http.ResponseWriter, r *http.Request, code Code, detail string, errs ...FieldError) {
	cs := codeStatus[code]
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(cs.status)
	_ = json.NewEncoder(w).Encode(Problem{
		Type: "about:blank", Title: cs.title, Status: cs.status, Detail: detail,
		Code: code, RequestID: RequestID(r.Context()), Errors: errs,
	})
}
