package mockserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func postJSON(t *testing.T, url, token string, body any) (int, map[string]any, http.Header) {
	t.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out, resp.Header
}

// A token expires after tokenTTL: the cart answers 401 token_expired,
// the refresh token buys a new pair, and the new token works.
func TestTokenExpiryAndRefresh(t *testing.T) {
	eps := map[string]Endpoint{EPLogin: {Latency: fixedMS(0)}, EPRefresh: {Latency: fixedMS(0)}, EPCart: {Latency: fixedMS(0)}}
	s := start(t, Config{Endpoints: eps, Auth: &Auth{TokenTTL: Duration(60 * time.Millisecond)}})
	base := "http://" + s.HTTPAddr
	st, login, _ := postJSON(t, base+"/api/login", "", map[string]string{"user": "u_1"})
	tok, _ := login["token"].(string)
	rt, _ := login["refresh_token"].(string)
	if st != 200 || !strings.HasPrefix(tok, "tok_u_1_") || !strings.HasPrefix(rt, "rt_u_1_") || login["expires_in"] != 1.0 {
		t.Fatalf("login %d %v", st, login)
	}
	cart := map[string]any{"sku": "SKU-1", "qty": 1}
	if st, _, _ := postJSON(t, base+"/api/cart", tok, cart); st != 201 {
		t.Fatalf("fresh token: %d", st)
	}
	// A forged token (another user's name on this MAC) is invalid.
	forged := strings.Replace(tok, "u_1", "u_2", 1)
	if st, body, _ := postJSON(t, base+"/api/cart", forged, cart); st != 401 || body["error"] != "token_invalid" {
		t.Fatalf("forged: %d %v", st, body)
	}
	time.Sleep(70 * time.Millisecond)
	st, body, h := postJSON(t, base+"/api/cart", tok, cart)
	if st != 401 || body["error"] != "token_expired" || !strings.Contains(h.Get("WWW-Authenticate"), "invalid_token") {
		t.Fatalf("expired: %d %v %v", st, body, h)
	}
	st, pair, _ := postJSON(t, base+"/api/refresh", "", map[string]string{"refresh_token": rt})
	if st != 200 || pair["token"] == tok {
		t.Fatalf("refresh %d %v", st, pair)
	}
	if st, _, _ := postJSON(t, base+"/api/cart", pair["token"].(string), cart); st != 201 {
		t.Fatalf("refreshed token: %d", st)
	}
	if st, _, _ := postJSON(t, base+"/api/refresh", "", map[string]string{"refresh_token": tok}); st != 401 {
		t.Fatalf("an access token refreshed: %d", st)
	}
	snap := s.Snapshot()
	if *snap.Auth != (AuthStats{Issued: 1, Refreshed: 1, Expired: 1, Invalid: 2}) {
		t.Fatalf("auth %+v", *snap.Auth)
	}
	if c := snap.Endpoints[EPCart]; c.Count != 4 || c.ErrorsByKind["status_401"] != 2 {
		t.Fatalf("cart %+v", c)
	}
	if r := snap.Endpoints[EPRefresh]; r.Count != 2 || r.ErrorsByKind["status_401"] != 1 {
		t.Fatalf("refresh %+v", r)
	}
}

// Without the auth section any tok_ token passes and there is no refresh.
func TestNoAuthKeepsPrefixCheck(t *testing.T) {
	s := start(t, Config{Endpoints: map[string]Endpoint{EPCart: {Latency: fixedMS(0)}}})
	base := "http://" + s.HTTPAddr
	if st, _, _ := postJSON(t, base+"/api/cart", "tok_anything", map[string]any{"sku": "a"}); st != 201 {
		t.Fatalf("cart %d", st)
	}
	if st, _, _ := postJSON(t, base+"/api/refresh", "", map[string]string{"refresh_token": "rt_x"}); st != 404 {
		t.Fatalf("refresh without auth: %d", st)
	}
	if s.Snapshot().Auth != nil {
		t.Fatal("auth stats without the section")
	}
}

// A token's time runs from the answer, not from before the service time:
// after a login (or refresh) slower than tokenTTL the token still works.
func TestTokenMintedWhenAnswered(t *testing.T) {
	eps := map[string]Endpoint{EPLogin: {Latency: fixedMS(500)}, EPRefresh: {Latency: fixedMS(500)}, EPCart: {Latency: fixedMS(0)}}
	s := start(t, Config{Endpoints: eps, Auth: &Auth{TokenTTL: Duration(300 * time.Millisecond), RefreshTTL: Duration(400 * time.Millisecond)}})
	base := "http://" + s.HTTPAddr
	cart := map[string]any{"sku": "SKU-1", "qty": 1}
	_, pair, _ := postJSON(t, base+"/api/login", "", map[string]string{"user": "u"})
	for _, from := range []string{"login", "refresh"} {
		tok, _ := pair["token"].(string)
		if st, body, _ := postJSON(t, base+"/api/cart", tok, cart); st != 201 {
			t.Fatalf("the token of a 500 ms %s, used at once: %d %v", from, st, body)
		}
		rt, _ := pair["refresh_token"].(string)
		var st int
		if st, pair, _ = postJSON(t, base+"/api/refresh", "", map[string]string{"refresh_token": rt}); st != 200 {
			t.Fatalf("the refresh token of a %s, used at once: %d %v", from, st, pair)
		}
	}
}
