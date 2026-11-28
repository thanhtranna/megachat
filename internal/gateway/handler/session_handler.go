package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/megachat/megachat/internal/common/auth"
)

type refreshRequest struct {
	Token string `json:"refresh_token"`
}

func (req refreshRequest) Validate() error {
	if strings.TrimSpace(req.Token) == "" {
		return errors.New("refresh_token required")
	}

	return nil
}

func RegisterSessionRoutes(mux *http.ServeMux, svc *auth.Service) {
	mux.HandleFunc("POST /api/v1/auth/refresh", func(w http.ResponseWriter, r *http.Request) {
		var req refreshRequest
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req) != nil {
			writeError(w, 400, "invalid_json", "refresh_token required")
			return
		}
		if err := req.Validate(); err != nil {
			writeError(w, http.StatusBadRequest, "validation", err.Error())
			return
		}
		pair, err := svc.Refresh(r.Context(), req.Token)
		if err != nil {
			writeError(w, 401, "invalid_refresh", "refresh token rejected; sign in again")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(pair)
	})
	mux.Handle("GET /api/v1/auth/sessions", svc.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sessions, err := svc.Sessions(r.Context(), auth.ClaimsFromContext(r.Context()).UserID)
		if err != nil {
			writeError(w, 503, "unavailable", "sessions unavailable")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(sessions)
	})))
	revoke := func(w http.ResponseWriter, r *http.Request) {
		c := auth.ClaimsFromContext(r.Context())
		sid := r.PathValue("sessionID")
		if sid == "" {
			sid = c.SessionID
		}
		if err := svc.Revoke(r.Context(), c.UserID, sid); err != nil {
			writeError(w, 503, "unavailable", "logout unavailable")
			return
		}
		w.WriteHeader(204)
	}
	mux.Handle("POST /api/v1/auth/logout", svc.Middleware(http.HandlerFunc(revoke)))
	mux.Handle("DELETE /api/v1/auth/sessions/{sessionID}", svc.Middleware(http.HandlerFunc(revoke)))
}
