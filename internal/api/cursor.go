package api

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/fatah-illah/wallet-risk-service/internal/store"
)

// cursorVersion prefixes every cursor, so the format can change without old cursors being
// misread.
const cursorVersion = "v1"

// Bounds on a cursor's time, well inside what PostgreSQL's timestamptz holds, so a forged cursor
// is a 400 and never a database error.
var (
	minCursorTime = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	maxCursorTime = time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
)

var errInvalidCursor = errors.New("invalid cursor")

// encodeCursor is the position after the last alert of a page, as opaque base64url text
// ("v1:<occurred_at in Unix microseconds>:<id>"). It only says where to continue: the filters
// always come from the request, so a forged or foreign cursor cannot reveal anything.
func encodeCursor(p store.Position) string {
	raw := cursorVersion + ":" + strconv.FormatInt(p.OccurredAt.UnixMicro(), 10) + ":" + p.ID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// decodeCursor parses a cursor from encodeCursor. Anything else, including a cursor whose time is
// out of range or whose id is not a canonical UUID, is errInvalidCursor.
func decodeCursor(s string) (store.Position, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return store.Position{}, errInvalidCursor
	}
	parts := strings.Split(string(raw), ":")
	if len(parts) != 3 || parts[0] != cursorVersion || !uuidPattern.MatchString(parts[2]) {
		return store.Position{}, errInvalidCursor
	}
	micros, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return store.Position{}, errInvalidCursor
	}
	t := time.UnixMicro(micros).UTC()
	if t.Before(minCursorTime) || t.After(maxCursorTime) {
		return store.Position{}, errInvalidCursor
	}
	return store.Position{OccurredAt: t, ID: parts[2]}, nil
}
