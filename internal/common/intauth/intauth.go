// Package intauth implements shared-secret authentication for internal
// service-to-service HTTP calls. Public endpoints (health, metrics, browser
// traffic) should NOT go through this — it is only for server-to-server.
//
// The caller attaches an X-Internal-Token header; the receiver compares it
// against its configured secret in constant time. Empty secret disables
// enforcement (intended for local dev; production must set a value).
package intauth

import (
	"crypto/subtle"
	"net/http"
)

// HeaderName is the HTTP header carrying the shared secret.
const HeaderName = "X-Internal-Token"

// Middleware returns a middleware that rejects requests whose X-Internal-Token
// header does not equal `secret`. If secret is empty, the middleware is a
// no-op — this is the dev default so local runs without the env var set
// continue to work.
func Middleware(secret string) func(http.Handler) http.Handler {
	if secret == "" {
		return func(next http.Handler) http.Handler { return next }
	}

	want := []byte(secret)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got := []byte(r.Header.Get(HeaderName))
			if subtle.ConstantTimeCompare(got, want) != 1 {
				http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
