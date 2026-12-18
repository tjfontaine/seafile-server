package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
)

const revokeTestRepo = "b1f2e3d4-0000-4000-8000-000000000001"

// A client that holds a sync token can revoke it itself (for example on sign-out or when a device
// is removed), and the token stops working at once, not when the auth cache expires.
func TestRevokeOwnSyncToken(t *testing.T) {
	tokens := map[string]string{"tok-a": "user@example.com"}
	var revoked []string
	oldLookup, oldRevoke := tokenLookup, tokenRevoke
	defer func() { tokenLookup, tokenRevoke = oldLookup, oldRevoke }()
	tokenLookup = func(repoID, token string) (string, error) {
		if repoID != revokeTestRepo {
			return "", nil
		}
		return tokens[token], nil
	}
	tokenRevoke = func(repoID, token string) error {
		revoked = append(revoked, repoID+"/"+token)
		delete(tokens, token)
		return nil
	}

	router := newHTTPRouter()
	do := func(method, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/repo/"+revokeTestRepo+"/token", nil)
		r = mux.SetURLVars(r, map[string]string{"repoid": revokeTestRepo})
		if token != "" {
			r.Header.Set("Seafile-Repo-Token", token)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		return w
	}

	// warm the cache as a sync request would
	tokenCache.Store("tok-a", &tokenInfo{repoID: revokeTestRepo, email: "user@example.com", expireTime: time.Now().Unix() + 3600})

	if w := do("GET", "tok-a"); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET: want 405, got %d", w.Code)
	}
	if w := do("DELETE", "tok-unknown"); w.Code != http.StatusForbidden {
		t.Fatalf("unknown token: want 403, got %d", w.Code)
	}
	w := do("DELETE", "tok-a")
	if w.Code != http.StatusOK {
		t.Fatalf("revoke: want 200, got %d %s", w.Code, w.Body.String())
	}
	var body map[string]bool
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || !body["revoked"] {
		t.Fatalf("revoke body: %q %v", w.Body.String(), err)
	}
	if len(revoked) != 1 || revoked[0] != revokeTestRepo+"/tok-a" {
		t.Fatalf("revoked %v", revoked)
	}
	if _, ok := tokenCache.Load("tok-a"); ok {
		t.Fatal("revoked token still in the auth cache")
	}
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Seafile-Repo-Token", "tok-a")
	if _, appErr := validateToken(req, revokeTestRepo, false); appErr == nil || appErr.Code != http.StatusForbidden {
		t.Fatalf("revoked token still accepted: %+v", appErr)
	}
}

func TestProtocolVersionAdvertisesExtensions(t *testing.T) {
	w := httptest.NewRecorder()
	handleProtocolVersion(w, httptest.NewRequest("GET", "/protocol-version", nil))
	var v struct {
		Version    int      `json:"version"`
		Extensions []string `json:"extensions"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	if v.Version != 2 {
		t.Fatalf("version %d: must stay 2 for stock clients", v.Version)
	}
	want := map[string]bool{"token-revoke": false, "expected-file-id": false, "verified-sync-upload": false}
	for _, e := range v.Extensions {
		if _, ok := want[e]; ok {
			want[e] = true
		}
	}
	for e, ok := range want {
		if !ok {
			t.Errorf("extension %q not advertised: %s", e, w.Body.String())
		}
	}
}
