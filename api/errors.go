package api

import (
	"encoding/json"
	"net/http"
)

// Error types group error codes by what the caller should do about them.
const (
	typeInvalidRequest = "invalid_request"
	typeAuthentication = "authentication"
	typeIdempotency    = "idempotency"
	typeConflict       = "conflict"
	typeNotFound       = "not_found"
	typeLimit          = "limit"
	typeUnavailable    = "unavailable"
	typeInternal       = "internal"
)

// Error is how every failure is reported:
// {"error":{"type","code","message","param"}}.
type Error struct {
	Status  int     `json:"-"`
	Type    string  `json:"type"`
	Code    string  `json:"code"`
	Message string  `json:"message"`
	Param   *string `json:"param"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func newError(status int, typ, code, message string) *Error {
	return &Error{Status: status, Type: typ, Code: code, Message: message}
}

func paramError(code, param, message string) *Error {
	if len(param) > 64 {
		param = param[:64]
	}
	return &Error{Status: http.StatusBadRequest, Type: typeInvalidRequest, Code: code, Message: message, Param: &param}
}

var (
	errInternal          = newError(http.StatusInternalServerError, typeInternal, "internal_error", "something went wrong on our side; it is safe to retry with the same Idempotency-Key")
	errLedgerUnavailable = newError(http.StatusServiceUnavailable, typeUnavailable, "ledger_unavailable", "the ledger did not answer in time; retry shortly")
	errBodyTooLarge      = newError(http.StatusRequestEntityTooLarge, typeInvalidRequest, "body_too_large", "the body may be at most 16 KiB")
	errCardData          = newError(http.StatusBadRequest, typeInvalidRequest, "card_data_rejected",
		"this sandbox never accepts card data; pick a scenario instead (the request was not stored or logged)")
)

type errorBody struct {
	Error *Error `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		status, b = errInternal.Status, mustMarshal(errorBody{errInternal})
	}
	writeRaw(w, status, b)
}

func writeRaw(w http.ResponseWriter, status int, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	w.Write(append(b, '\n'))
}

func writeError(w http.ResponseWriter, e *Error) { writeJSON(w, e.Status, errorBody{e}) }

func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
