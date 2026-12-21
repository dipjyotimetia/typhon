package httpobs

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// PhaseRetryAfter is the extra phase that carries a response's
// Retry-After hint: the wait the server asked the client to make before
// trying again, not time the op spent (contracts/TIMING.md: phases are
// informative). An op reports it only when its response failed and named
// a wait, so the phase's count is how many refusals carried a hint and
// its percentiles are the waits asked for.
const PhaseRetryAfter = "retry_after"

// maxRetryAfter bounds a hint, so a far-future date cannot make an
// unbounded sample.
const maxRetryAfter = 24 * time.Hour

// RetryAfter parses a Retry-After header value (RFC 9110 10.2.3): a
// number of seconds or an HTTP date, read against now. A date in the
// past is a wait of 0. It reports false when the value is empty or
// neither form.
func RetryAfter(v string, now time.Time) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n < 0 {
			return 0, false
		}
		if n > int64(maxRetryAfter/time.Second) {
			return maxRetryAfter, true
		}
		return time.Duration(n) * time.Second, true
	}
	t, err := http.ParseTime(v)
	if err != nil {
		return 0, false
	}
	return min(max(t.Sub(now), 0), maxRetryAfter), true
}
