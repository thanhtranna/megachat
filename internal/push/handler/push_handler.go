package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/push/service"
)

// PushHandler exposes HTTP endpoints for the push delivery service.
// In production, chat-service publishes to NATS and push-service
// consumes from there. This HTTP API is for admin tooling and debugging.
type PushHandler struct {
	svc *service.PushService
	log zerolog.Logger
}

func NewPushHandler(svc *service.PushService, log zerolog.Logger) *PushHandler {
	return &PushHandler{svc: svc, log: log}
}

func (h *PushHandler) RegisterRoutes(mux *http.ServeMux) {
	h.RegisterRoutesWith(mux, func(next http.Handler) http.Handler { return next })
}

// RegisterRoutesWith mounts push endpoints with the given middleware wrapping
// every handler. Pass intauth.Middleware(secret) to enforce the shared-secret
// header in production.
func (h *PushHandler) RegisterRoutesWith(mux *http.ServeMux, mw func(http.Handler) http.Handler) {
	mux.Handle("POST /push/deliver", mw(http.HandlerFunc(h.handleDeliver)))
	mux.Handle("GET /push/stats", mw(http.HandlerFunc(h.handleStats)))
}

type DeliverRequest struct {
	MessageID    string          `json:"msg_id"`
	RoomID       string          `json:"room_id"`
	SenderID     string          `json:"sender_id"`
	RecipientIDs []string        `json:"recipient_ids"`
	Content      json.RawMessage `json:"message"`
	Priority     string          `json:"priority"` // normal, high, urgent
}

func (h *PushHandler) handleDeliver(w http.ResponseWriter, r *http.Request) {
	var req DeliverRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}

	if err := req.Validate(); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	envelope := &service.PushEnvelope{
		MessageID:    req.MessageID,
		RoomID:       req.RoomID,
		SenderID:     req.SenderID,
		RecipientIDs: req.RecipientIDs,
		Content:      req.Content,
		Priority:     req.Priority,
	}

	if err := h.svc.Deliver(envelope); err != nil {
		h.log.Error().Err(err).Str("msg_id", req.MessageID).Msg("delivery failed")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"accepted": false,
			"error":    err.Error(),
		})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"accepted": true})
}

func (h *PushHandler) handleStats(w http.ResponseWriter, r *http.Request) {
	stats := h.svc.Stats()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

// Validate checks delivery routing and the optional priority.
func (req DeliverRequest) Validate() error {
	if strings.TrimSpace(req.MessageID) == "" || strings.TrimSpace(req.RoomID) == "" || len(req.RecipientIDs) == 0 {
		return errors.New("message_id, room_id, and recipient_ids required")
	}
	for _, id := range req.RecipientIDs {
		if strings.TrimSpace(id) == "" {
			return errors.New("recipient_ids must not contain empty IDs")
		}
	}

	switch req.Priority {
	case "", "normal", "high", "urgent":
		return nil
	default:
		return errors.New("priority must be normal, high or urgent")
	}
}
