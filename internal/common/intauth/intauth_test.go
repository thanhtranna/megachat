package intauth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
}

func TestMiddleware_EmptySecretIsPassthrough(t *testing.T) {
	mw := Middleware("")
	h := mw(okHandler())

	req := httptest.NewRequest("POST", "/", nil) // no header set
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("empty secret must act as no-op, got %d", rr.Code)
	}
}

func TestMiddleware_RejectsMissingHeader(t *testing.T) {
	h := Middleware("s3cret")(okHandler())

	req := httptest.NewRequest("POST", "/", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("missing header: want 401, got %d", rr.Code)
	}
}

func TestMiddleware_RejectsWrongToken(t *testing.T) {
	h := Middleware("s3cret")(okHandler())

	req := httptest.NewRequest("POST", "/", nil)
	req.Header.Set(HeaderName, "nope")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: want 401, got %d", rr.Code)
	}
}

func TestMiddleware_AcceptsCorrectToken(t *testing.T) {
	h := Middleware("s3cret")(okHandler())

	req := httptest.NewRequest("POST", "/", nil)
	req.Header.Set(HeaderName, "s3cret")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("correct token: want 200, got %d", rr.Code)
	}
}
