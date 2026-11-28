package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/presence/service"
)

// PresenceHandler exposes HTTP endpoints for presence queries.
// In production, gateway pods call this via gRPC for low latency.
// This HTTP layer exists for debugging and admin tooling.
type PresenceHandler struct {
	svc *service.PresenceService
	log zerolog.Logger
}

func NewPresenceHandler(svc *service.PresenceService, log zerolog.Logger) *PresenceHandler {
	return &PresenceHandler{svc: svc, log: log}
}

// RegisterRoutes adds presence endpoints to the given mux. All endpoints are
// server-to-server; callers should use RegisterRoutesWith to apply an auth
// middleware in production.
func (h *PresenceHandler) RegisterRoutes(mux *http.ServeMux) {
	h.RegisterRoutesWith(mux, func(next http.Handler) http.Handler { return next })
}

// RegisterRoutesWith mounts presence endpoints with the given middleware
// wrapping every handler. Pass intauth.Middleware(secret) to enforce the
// shared-secret header, or a no-op for dev.
func (h *PresenceHandler) RegisterRoutesWith(mux *http.ServeMux, mw func(http.Handler) http.Handler) {
	mux.Handle("POST /presence/update", mw(http.HandlerFunc(h.handleUpdate)))
	mux.Handle("GET /presence/{userID}", mw(http.HandlerFunc(h.handleGetStatus)))
	mux.Handle("POST /presence/bulk", mw(http.HandlerFunc(h.handleBulkStatus)))
	mux.Handle("GET /presence/stats", mw(http.HandlerFunc(h.handleStats)))
}

type UpdateRequest struct {
	UserID   string `json:"user_id"`
	DeviceID string `json:"device_id"`
	Status   string `json:"status"` // online, away, dnd, typing, offline
}

func (h *PresenceHandler) handleUpdate(w http.ResponseWriter, r *http.Request) {
	var req UpdateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}

	if err := req.Validate(); err != nil {
		presenceValidationError(w, err)
		return
	}

	applied := h.svc.UpdatePresence(req.UserID, req.DeviceID, req.Status)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"applied": applied})
}

func (h *PresenceHandler) handleGetStatus(w http.ResponseWriter, r *http.Request) {
	userID := r.PathValue("userID")
	if userID == "" {
		http.Error(w, `{"error":"user_id required"}`, http.StatusBadRequest)
		return
	}

	status := h.svc.GetStatus(userID)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{
		"user_id": userID,
		"status":  status,
	})
}

type BulkRequest struct {
	UserIDs []string `json:"user_ids"`
}

type BulkResponseEntry struct {
	UserID string `json:"user_id"`
	Status string `json:"status"`
}

func (h *PresenceHandler) handleBulkStatus(w http.ResponseWriter, r *http.Request) {
	var req BulkRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}

	if err := req.Validate(); err != nil {
		presenceValidationError(w, err)
		return
	}

	results := h.svc.GetBulkStatus(req.UserIDs)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(results)
}

func (h *PresenceHandler) handleStats(w http.ResponseWriter, r *http.Request) {
	stats := h.svc.Stats()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

// Validate checks the presence update before it is applied.
func (req UpdateRequest) Validate() error {
	if strings.TrimSpace(req.UserID) == "" || req.Status == "" {
		return errors.New("user_id and status required")
	}
	switch req.Status {
	case "online", "away", "dnd", "typing", "offline":
		return nil
	default:
		return errors.New("status must be online, away, dnd, typing or offline")
	}
}

// Validate checks the bulk query size and each requested user.
func (req BulkRequest) Validate() error {
	if len(req.UserIDs) == 0 {
		return errors.New("user_ids required")
	}
	if len(req.UserIDs) > 1000 {
		return errors.New("max 1000 user_ids per request")
	}
	for _, id := range req.UserIDs {
		if strings.TrimSpace(id) == "" {
			return errors.New("user_ids must not contain empty IDs")
		}
	}
	return nil
}

func presenceValidationError(w http.ResponseWriter, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}
