// Package api serves the read-only alerts API (docs/api.md):
//
//	GET /api/v1/alerts?walletId=&rule=&from=&to=&cursor=&limit=
//	GET /api/v1/alerts/{id}
//
// It has no authentication (docs/PLAN.md, "Alerts API"). Errors are RFC 9457 problem+json with a
// stable code and the request id; they never echo request input or internal error text.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/httpserver"
	"github.com/fatah-illah/wallet-risk-service/internal/rules"
	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// Page size bounds.
const (
	DefaultLimit = 20
	MaxLimit     = 100
)

// uuidPattern is a canonical UUID, any version, upper or lower case.
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

var knownRules = []string{rules.LargeTransfer, rules.Velocity, rules.TopUpThenDrain}

// Store reads alerts. *store.Alerts implements it.
type Store interface {
	List(ctx context.Context, q store.AlertQuery) ([]store.Alert, error)
	Get(ctx context.Context, id string) (store.Alert, error)
}

// Alert is an alert as the API returns it: the columns of alerts, in camelCase.
type Alert struct {
	ID         string          `json:"id"`
	Rule       string          `json:"rule"`
	WalletID   string          `json:"walletId"`
	EventID    string          `json:"eventId"`
	Amount     int64           `json:"amount"`
	Details    json.RawMessage `json:"details"`
	OccurredAt time.Time       `json:"occurredAt"`
	CreatedAt  time.Time       `json:"createdAt"`
}

// Page is one page of alerts, newest first. NextCursor is null on the last page.
type Page struct {
	Items      []Alert `json:"items"`
	NextCursor *string `json:"nextCursor"`
}

// Routes returns the API's routes for httpserver.Options.Routes.
func Routes(s Store, log *slog.Logger) map[string]http.Handler {
	h := handlers{store: s, log: log}
	return map[string]http.Handler{
		"GET /api/v1/alerts":      http.HandlerFunc(h.list),
		"GET /api/v1/alerts/{id}": http.HandlerFunc(h.get),
	}
}

type handlers struct {
	store Store
	log   *slog.Logger
}

func (h handlers) list(w http.ResponseWriter, r *http.Request) {
	q, cursorErr, fieldErrs := parseListQuery(r)
	if len(fieldErrs) > 0 {
		httpserver.WriteProblem(w, r, httpserver.CodeValidationFailed, "One or more query parameters are invalid", fieldErrs...)
		return
	}
	if cursorErr {
		httpserver.WriteProblem(w, r, httpserver.CodeMalformedRequest, "Invalid cursor")
		return
	}

	// One row more than the page shows whether another page follows.
	limit := q.Limit
	q.Limit++
	alerts, err := h.store.List(r.Context(), q)
	if err != nil {
		h.internalError(w, r, err)
		return
	}
	page := Page{Items: make([]Alert, 0, min(len(alerts), limit))}
	if len(alerts) > limit {
		alerts = alerts[:limit]
		last := alerts[limit-1]
		next := encodeCursor(store.Position{OccurredAt: last.OccurredAt, ID: last.ID})
		page.NextCursor = &next
	}
	for _, a := range alerts {
		page.Items = append(page.Items, toAPI(a))
	}
	writeJSON(w, page)
}

func (h handlers) get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	// A malformed id cannot name an alert: the same 404 as an unknown one.
	if !uuidPattern.MatchString(id) {
		httpserver.WriteProblem(w, r, httpserver.CodeNotFound, "Alert not found")
		return
	}
	a, err := h.store.Get(r.Context(), strings.ToLower(id))
	if errors.Is(err, store.ErrNotFound) {
		httpserver.WriteProblem(w, r, httpserver.CodeNotFound, "Alert not found")
		return
	}
	if err != nil {
		h.internalError(w, r, err)
		return
	}
	writeJSON(w, toAPI(a))
}

// internalError logs err in full and answers 500 without it.
func (h handlers) internalError(w http.ResponseWriter, r *http.Request, err error) {
	h.log.Error("alerts API", "requestId", httpserver.RequestID(r.Context()), "error", err)
	httpserver.WriteProblem(w, r, httpserver.CodeInternalError, "An unexpected error occurred")
}

// parseListQuery reads the list parameters. Every invalid parameter is reported, each by name
// and rule, never by value. A cursor that cannot be decoded is reported separately (400
// MALFORMED_REQUEST, as in wallet-ledger-api). Unknown parameters are ignored.
func parseListQuery(r *http.Request) (q store.AlertQuery, badCursor bool, errs []httpserver.FieldError) {
	values := r.URL.Query()
	fail := func(field, msg string) { errs = append(errs, httpserver.FieldError{Field: field, Message: msg}) }
	one := func(name string) (string, bool) {
		switch v := values[name]; len(v) {
		case 0:
			return "", false
		case 1:
			return v[0], true
		default:
			fail(name, "must be given at most once")
			return "", false
		}
	}

	q.Limit = DefaultLimit
	if v, ok := one("limit"); ok {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > MaxLimit {
			fail("limit", "must be an integer from 1 to 100")
		} else {
			q.Limit = n
		}
	}
	if v, ok := one("walletId"); ok {
		if !uuidPattern.MatchString(v) {
			fail("walletId", "must be a UUID")
		} else {
			q.WalletID = strings.ToLower(v)
		}
	}
	if v, ok := one("rule"); ok {
		if !slices.Contains(knownRules, v) {
			fail("rule", "must be one of LARGE_TRANSFER, VELOCITY, TOPUP_THEN_DRAIN")
		} else {
			q.Rule = v
		}
	}
	timeParam := func(name string) *time.Time {
		v, ok := one(name)
		if !ok {
			return nil
		}
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil || t.Before(minCursorTime) || t.After(maxCursorTime) {
			fail(name, "must be an RFC 3339 date and time from year 1 to 9999, such as 2026-12-02T08:00:00Z")
			return nil
		}
		t = t.UTC()
		return &t
	}
	q.From, q.To = timeParam("from"), timeParam("to")
	if q.From != nil && q.To != nil && !q.From.Before(*q.To) {
		fail("to", "must be after from")
	}
	if v, ok := one("cursor"); ok {
		p, err := decodeCursor(v)
		if err != nil {
			badCursor = true
		} else {
			q.After = &p
		}
	}
	slices.SortStableFunc(errs, func(a, b httpserver.FieldError) int { return strings.Compare(a.Field, b.Field) })
	return q, badCursor, errs
}

func toAPI(a store.Alert) Alert {
	return Alert{
		ID: a.ID, Rule: a.Rule, WalletID: a.WalletID, EventID: a.EventID, Amount: a.Amount,
		Details: a.Details, OccurredAt: a.OccurredAt, CreatedAt: a.CreatedAt,
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}
