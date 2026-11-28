package handler

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/chat/service"
	"github.com/megachat/megachat/internal/common/auth"
)

// ChatHandler exposes HTTP endpoints for room management and message history.
// Public routes require access JWTs. Membership checks used by the gateway
// additionally require the internal secret via RegisterRoutesWith.
type ChatHandler struct {
	syncRepo repository.SyncRepository
	svc      *service.ChatService
	log      zerolog.Logger
	auth     *auth.Service
}

func NewChatHandler(svc *service.ChatService, log zerolog.Logger, authSvc *auth.Service) *ChatHandler {
	return &ChatHandler{svc: svc, log: log, auth: authSvc}
}

// RegisterRoutes authenticates public routes but leaves internal checks open (tests only).
func (h *ChatHandler) RegisterRoutes(mux *http.ServeMux) {
	h.RegisterRoutesWith(mux, func(next http.Handler) http.Handler { return next })
}

// RegisterRoutesWith protects internal membership checks with mw.
// Public room routes always authenticate the user and enforce access rules.
func (h *ChatHandler) RegisterRoutesWith(mux *http.ServeMux, mw func(http.Handler) http.Handler) {
	h.registerSync(mux)
	mux.Handle("GET /rooms", h.auth.Middleware(http.HandlerFunc(h.handleUserRooms)))
	mux.Handle("GET /rooms/{roomID}/messages", h.auth.Middleware(h.requireMember(http.HandlerFunc(h.handleGetHistory))))
	mux.Handle("POST /rooms", h.auth.Middleware(http.HandlerFunc(h.handleCreateRoom)))
	mux.Handle("GET /rooms/{roomID}", h.auth.Middleware(h.requireMember(http.HandlerFunc(h.handleGetRoom))))
	mux.Handle("POST /rooms/{roomID}/members/{userID}", h.auth.Middleware(h.requireOwner(http.HandlerFunc(h.handleAddMember))))
	mux.Handle("DELETE /rooms/{roomID}/members/{userID}", h.auth.Middleware(h.requireOwner(http.HandlerFunc(h.handleRemoveMember))))
	mux.Handle("GET /internal/rooms/{roomID}/members/{userID}", mw(http.HandlerFunc(h.handleCheckMember)))
}

func (h *ChatHandler) handleGetHistory(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomID")
	beforeID := r.URL.Query().Get("before_id")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))

	msgs, hasMore, err := h.svc.GetHistory(r.Context(), roomID, beforeID, limit)
	if err != nil {
		h.log.Error().Err(err).Str("room_id", roomID).Msg("get history failed")
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"messages": msgs,
		"has_more": hasMore,
	})
}

type createRoomRequest struct {
	Name      string   `json:"name"`
	Type      string   `json:"type"`
	CreatedBy string   `json:"created_by"`
	MemberIDs []string `json:"member_ids"`
}

func (req *createRoomRequest) Validate() error {
	name, kind, members, err := repository.NormalizeRoom(req.Name, req.Type, req.CreatedBy, req.MemberIDs)
	if err != nil {
		return err
	}
	req.Name, req.Type, req.MemberIDs = name, kind, members
	return nil
}

func (h *ChatHandler) handleCreateRoom(w http.ResponseWriter, r *http.Request) {
	var req createRoomRequest
	if err := decodeRoomRequest(w, r, &req); err != nil {
		http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
		return
	}

	req.CreatedBy = auth.ClaimsFromContext(r.Context()).UserID
	if err := req.Validate(); err != nil {
		roomValidationError(w, err)
		return
	}
	room, err := h.svc.CreateRoom(r.Context(), req.Name, req.Type, req.CreatedBy, req.MemberIDs)
	if err != nil {
		if errors.Is(err, repository.ErrValidation) {
			roomValidationError(w, err)
			return
		}

		h.log.Error().Err(err).Msg("create room failed")
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(room)
}

func (h *ChatHandler) handleGetRoom(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomID")
	room, err := h.svc.GetRoom(r.Context(), roomID)
	if err != nil {
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	if room == nil {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(room)
}

func (h *ChatHandler) handleAddMember(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomID")
	userID := r.PathValue("userID")
	if err := h.svc.AddMember(r.Context(), roomID, userID); err != nil {
		if errors.Is(err, repository.ErrValidation) {
			roomValidationError(w, err)
			return
		}

		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *ChatHandler) handleRemoveMember(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomID")
	userID := r.PathValue("userID")
	if err := h.svc.RemoveMember(r.Context(), roomID, userID); err != nil {
		if errors.Is(err, repository.ErrValidation) {
			roomValidationError(w, err)
			return
		}

		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *ChatHandler) requireMember(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		allowed, err := h.svc.IsMember(r.Context(), r.PathValue("roomID"), auth.ClaimsFromContext(r.Context()).UserID)
		if err != nil {
			http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
			return
		}

		if !allowed {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}

		next.ServeHTTP(w, r)
	})
}
func (h *ChatHandler) requireOwner(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		room, err := h.svc.GetRoom(r.Context(), r.PathValue("roomID"))
		if err != nil {
			http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
			return
		}

		if room == nil || room.CreatedBy != auth.ClaimsFromContext(r.Context()).UserID {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}

		next.ServeHTTP(w, r)
	})
}
func (h *ChatHandler) handleCheckMember(w http.ResponseWriter, r *http.Request) {
	allowed, err := h.svc.IsMember(r.Context(), r.PathValue("roomID"), r.PathValue("userID"))
	if err != nil {
		http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
		return
	}

	if !allowed {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *ChatHandler) handleUserRooms(w http.ResponseWriter, r *http.Request) {
	rooms, err := h.svc.GetUserRooms(r.Context(), auth.ClaimsFromContext(r.Context()).UserID)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rooms)
}

func decodeRoomRequest(w http.ResponseWriter, r *http.Request, dst any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := decoder.Decode(dst); err != nil {
		return err
	}

	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("body must contain one JSON object")
	}

	return nil
}

func roomValidationError(w http.ResponseWriter, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": "validation", "message": err.Error()})
}
