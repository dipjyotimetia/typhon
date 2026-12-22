package mockserver

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Auth makes the shop's tokens expire: a token from POST /api/login is
// good for TokenTTL, after which the cart and checkout answer 401 with
// {"error":"token_expired"}; the refresh token that comes with it buys a
// new pair at POST /api/refresh for RefreshTTL.
type Auth struct {
	TokenTTL Duration `json:"tokenTTL" yaml:"tokenTTL"`
	// RefreshTTL is how long a refresh token is good for (default 30m).
	RefreshTTL Duration `json:"refreshTTL,omitempty" yaml:"refreshTTL,omitempty"`
}

func (a *Auth) validate() error {
	if a == nil {
		return nil
	}
	if a.TokenTTL < Duration(time.Millisecond) || a.RefreshTTL < 0 {
		return errors.New("tokenTTL must be at least 1ms and refreshTTL not negative")
	}
	return nil
}

// AuthStats are the tokens issued by a login and by a refresh, and the
// requests answered 401 because their token (or refresh token) had
// expired or was not one the server issued.
type AuthStats struct {
	Issued    int64 `json:"issued"`
	Refreshed int64 `json:"refreshed"`
	Expired   int64 `json:"expired"`
	Invalid   int64 `json:"invalid"`
}

// authState mints and checks stateless tokens:
// <prefix><user>_<expiry, unix ms, base36>_<8 hex of an HMAC of them>,
// so checking one takes no shared map.
type authState struct {
	key                                 []byte
	ttl, refreshTTL                     time.Duration
	issued, refreshed, expired, invalid atomic.Int64
}

func newAuth(a *Auth, seed uint64) *authState {
	if a == nil {
		return nil
	}
	k := sha256.New()
	k.Write([]byte("typhon-mock-auth"))
	_ = binary.Write(k, binary.LittleEndian, seed)
	st := &authState{key: k.Sum(nil), ttl: a.TokenTTL.d(), refreshTTL: a.RefreshTTL.d()}
	if st.refreshTTL == 0 {
		st.refreshTTL = 30 * time.Minute
	}
	return st
}

func (a *authState) mac(prefix, user, exp string) string {
	m := hmac.New(sha256.New, a.key)
	m.Write([]byte(prefix))
	m.Write([]byte(user))
	m.Write([]byte{'|'})
	m.Write([]byte(exp))
	return hex.EncodeToString(m.Sum(nil)[:4])
}

func (a *authState) mint(prefix, user string, ttl time.Duration) string {
	exp := strconv.FormatInt(time.Now().Add(ttl).UnixMilli(), 36)
	return prefix + user + "_" + exp + "_" + a.mac(prefix, user, exp)
}

// Token verdicts.
const (
	tokenOK = iota
	tokenExpired
	tokenInvalid
)

// check reads a token minted with prefix: its user and verdict.
func (a *authState) check(tok, prefix string) (string, int) {
	rest, ok := strings.CutPrefix(tok, prefix)
	if !ok {
		return "", tokenInvalid
	}
	i := strings.LastIndexByte(rest, '_')
	if i < 0 {
		return "", tokenInvalid
	}
	mac := rest[i+1:]
	rest = rest[:i]
	j := strings.LastIndexByte(rest, '_')
	if j < 1 {
		return "", tokenInvalid
	}
	user, exp := rest[:j], rest[j+1:]
	if !hmac.Equal([]byte(mac), []byte(a.mac(prefix, user, exp))) {
		return "", tokenInvalid
	}
	ms, err := strconv.ParseInt(exp, 36, 64)
	if err != nil {
		return "", tokenInvalid
	}
	if time.Now().UnixMilli() >= ms {
		return user, tokenExpired
	}
	return user, tokenOK
}

func (a *authState) snapshot() *AuthStats {
	return &AuthStats{Issued: a.issued.Load(), Refreshed: a.refreshed.Load(), Expired: a.expired.Load(), Invalid: a.invalid.Load()}
}

func (a *authState) reset() {
	a.issued.Store(0)
	a.refreshed.Store(0)
	a.expired.Store(0)
	a.invalid.Store(0)
}

// count records a 401 the server answered for verdict v.
func (a *authState) count(v int) {
	if v == tokenExpired {
		a.expired.Add(1)
	} else {
		a.invalid.Add(1)
	}
}

// pair is a login's or a refresh's answer: a new token and refresh token,
// whose times to live run from now.
func (a *authState) pair(user string) map[string]any {
	return map[string]any{
		"token":              a.mint("tok_", user, a.ttl),
		"refresh_token":      a.mint("rt_", user, a.refreshTTL),
		"user":               user,
		"expires_in":         int(math.Ceil(a.ttl.Seconds())),
		"refresh_expires_in": int(math.Ceil(a.refreshTTL.Seconds())),
	}
}

// unauthorized is a 401's body and its WWW-Authenticate header.
func unauthorized(w http.ResponseWriter, v int) map[string]string {
	if v == tokenExpired {
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token", error_description="token expired"`)
		return map[string]string{"error": "token_expired"}
	}
	w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	return map[string]string{"error": "token_invalid"}
}

// refused records a 401 ep answered for verdict v.
func (s *Server) refused(ep string, v int) {
	if s.auth != nil {
		s.auth.count(v)
	}
	if v == tokenInvalid {
		s.stats.refusedToken(ep)
	}
}

// authorize checks a request's bearer token. Without the auth section
// any "Bearer tok_" passes, as before. On a refusal it returns the 401
// body and the verdict.
func (s *Server) authorize(w http.ResponseWriter, r *http.Request) (map[string]string, int) {
	h := r.Header.Get("Authorization")
	if s.auth == nil {
		if strings.HasPrefix(h, "Bearer tok_") {
			return nil, tokenOK
		}
		return map[string]string{"error": "missing bearer token"}, tokenInvalid
	}
	tok, ok := strings.CutPrefix(h, "Bearer ")
	v := tokenInvalid
	if ok {
		_, v = s.auth.check(tok, "tok_")
	}
	if v == tokenOK {
		return nil, tokenOK
	}
	return unauthorized(w, v), v
}

func (s *Server) handleRefresh(w http.ResponseWriter, r *http.Request) {
	entry := time.Now()
	raw, _ := readBody(r)
	var req struct {
		RefreshToken string `json:"refresh_token"`
	}
	if json.Unmarshal(raw, &req) != nil || req.RefreshToken == "" {
		s.reply(w, r, entry, EPRefresh, len(raw), http.StatusBadRequest, map[string]string{"error": `body must be {"refresh_token": "..."}`})
		return
	}
	user, v := s.auth.check(req.RefreshToken, "rt_")
	if v != tokenOK {
		if s.reply(w, r, entry, EPRefresh, len(raw), http.StatusUnauthorized, unauthorized(w, v)) {
			s.refused(EPRefresh, v)
		}
		return
	}
	if s.reply(w, r, entry, EPRefresh, len(raw), http.StatusOK, func() any { return s.auth.pair(user) }) {
		s.auth.refreshed.Add(1)
	}
}
