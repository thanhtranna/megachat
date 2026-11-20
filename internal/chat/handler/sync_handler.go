package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/oklog/ulid/v2"

	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/common/auth"
	"github.com/megachat/megachat/internal/common/metrics"
)

func (h *ChatHandler) WithSync(repo repository.SyncRepository) *ChatHandler {
	h.syncRepo = repo
	return h
}
func (h *ChatHandler) registerSync(mux *http.ServeMux) {
	routes := map[string]http.HandlerFunc{
		"GET /rooms/{roomID}/checkpoint":                  h.handleCheckpoint,
		"GET /rooms/{roomID}/sync":                        h.handleSync,
		"POST /rooms/{roomID}/receipts":                   h.handleReceipt,
		"GET /rooms/{roomID}/receipts":                    h.handleReceipts,
		"GET /rooms/{roomID}/messages/{messageID}/status": h.handleMessageStatus,
	}
	for path, fn := range routes {
		mux.Handle(path, h.auth.Middleware(h.requireMember(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if h.syncRepo == nil {
				http.Error(w, "sync unavailable", http.StatusServiceUnavailable)
				return
			}
			fn(w, r)
		}))))
	}
}
func respond(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}
func (h *ChatHandler) handleSync(w http.ResponseWriter, r *http.Request) {
	if !r.URL.Query().Has("after_id") {
		h.handleCommitSync(w, r)
		return
	}
	after := r.URL.Query().Get("after_id")
	if after != "" {
		if _, err := ulid.ParseStrict(after); err != nil {
			http.Error(w, "invalid after_id", http.StatusBadRequest)
			return
		}
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 100
	}
	room := r.PathValue("roomID")
	msgs, err := h.syncRepo.After(r.Context(), room, after, limit+1)
	if err != nil {
		http.Error(w, "sync unavailable", http.StatusServiceUnavailable)
		return
	}
	more := len(msgs) > limit
	if more {
		msgs = msgs[:limit]
	}
	next := after
	if len(msgs) > 0 {
		next = msgs[len(msgs)-1].ID
	}
	receipts, err := h.syncRepo.Receipts(r.Context(), room)
	if err != nil {
		http.Error(w, "receipts unavailable", http.StatusServiceUnavailable)
		return
	}
	own := repository.Receipt{UserID: auth.ClaimsFromContext(r.Context()).UserID}
	for _, receipt := range receipts {
		if receipt.UserID == own.UserID {
			own = receipt
		}
	}
	unread, err := h.syncRepo.After(r.Context(), room, own.ReadID, 101)
	if err != nil {
		http.Error(w, "unread state unavailable", http.StatusServiceUnavailable)
		return
	}
	count := 0
	for _, m := range unread {
		if m.SenderID != own.UserID {
			count++
		}
	}
	respond(w, map[string]any{"messages": msgs, "has_more": more, "next_cursor": next, "receipt": own, "unread_count": count, "unread_count_is_lower_bound": len(unread) == 101})
}

type receiptRequest struct {
	Kind      string `json:"kind"`
	MessageID string `json:"message_id"`
}

func (req receiptRequest) Validate() error {
	if req.Kind != "read" && req.Kind != "delivered" {
		return errors.New("invalid receipt")
	}
	if _, err := ulid.ParseStrict(req.MessageID); err != nil {
		return errors.New("invalid message_id")
	}
	return nil
}

func (h *ChatHandler) handleReceipt(w http.ResponseWriter, r *http.Request) {
	var req receiptRequest
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&req) != nil {
		http.Error(w, "invalid receipt", http.StatusBadRequest)
		return
	}
	if err := req.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	msg, err := h.syncRepo.GetMessage(r.Context(), r.PathValue("roomID"), req.MessageID)
	if err != nil {
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
		return
	}
	if msg == nil {
		http.Error(w, "message not found", http.StatusNotFound)
		return
	}
	if err = h.syncRepo.Advance(r.Context(), msg.RoomID, auth.ClaimsFromContext(r.Context()).UserID, req.Kind, msg.ID); err != nil {
		http.Error(w, "receipt unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func (h *ChatHandler) memberReceipts(r *http.Request) ([]repository.Receipt, error) {
	receipts, err := h.syncRepo.Receipts(r.Context(), r.PathValue("roomID"))
	if err != nil {
		return nil, err
	}
	room, err := h.svc.GetRoom(r.Context(), r.PathValue("roomID"))
	if err != nil {
		return nil, err
	}
	out := []repository.Receipt{}
	if room != nil {
		members := map[string]bool{}
		for _, id := range room.MemberIDs {
			members[id] = true
		}
		for _, receipt := range receipts {
			if members[receipt.UserID] {
				out = append(out, receipt)
			}
		}
	}
	return out, nil
}
func (h *ChatHandler) handleReceipts(w http.ResponseWriter, r *http.Request) {
	receipts, err := h.memberReceipts(r)
	if err != nil {
		http.Error(w, "receipts unavailable", http.StatusServiceUnavailable)
		return
	}
	respond(w, receipts)
}
func (h *ChatHandler) handleMessageStatus(w http.ResponseWriter, r *http.Request) {
	msg, err := h.syncRepo.GetMessage(r.Context(), r.PathValue("roomID"), r.PathValue("messageID"))
	if err != nil {
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
		return
	}
	if msg == nil {
		http.Error(w, "message not persisted", http.StatusNotFound)
		return
	}
	receipts, err := h.memberReceipts(r)
	if err != nil {
		http.Error(w, "receipts unavailable", http.StatusServiceUnavailable)
		return
	}
	delivered, read := []string{}, []string{}
	for _, receipt := range receipts {
		if receipt.UserID == msg.SenderID {
			continue
		}
		if msg.Sequence > 0 && receipt.DeliveredSequence >= msg.Sequence {
			delivered = append(delivered, receipt.UserID)
		}
		if msg.Sequence > 0 && receipt.ReadSequence >= msg.Sequence {
			read = append(read, receipt.UserID)
		}
	}
	respond(w, map[string]any{"message_id": msg.ID, "state": "persisted", "delivered_to": delivered, "read_by": read})
}

type commitReader interface {
	Head(context.Context, string) (int64, error)
	AfterSequence(context.Context, string, int64, int) ([]*repository.Message, int64, error)
}

func (h *ChatHandler) handleCheckpoint(w http.ResponseWriter, r *http.Request) {
	repo, ok := h.syncRepo.(commitReader)
	if !ok {
		http.Error(w, "commit sync unavailable", http.StatusServiceUnavailable)
		return
	}
	head, err := repo.Head(r.Context(), r.PathValue("roomID"))
	if err != nil {
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
		return
	}
	respond(w, map[string]string{"cursor": strconv.FormatInt(head, 10)})
}
func (h *ChatHandler) handleCommitSync(w http.ResponseWriter, r *http.Request) {
	outcome := "error"
	defer func() { metrics.SyncRequests.WithLabelValues(outcome).Inc() }()
	repo, ok := h.syncRepo.(commitReader)
	if !ok {
		http.Error(w, "commit sync unavailable", http.StatusServiceUnavailable)
		return
	}
	cursor, err := repository.ParseCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		outcome = "invalid"
		http.Error(w, "invalid cursor", http.StatusBadRequest)
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 100
	}
	room := r.PathValue("roomID")
	rows, head, err := repo.AfterSequence(r.Context(), room, cursor, limit+1)
	if err != nil {
		code := http.StatusServiceUnavailable
		outcome = "error"
		if errors.Is(err, repository.ErrCursorExpired) {
			code = http.StatusGone
			outcome = "expired"
		}
		if errors.Is(err, repository.ErrCursorAhead) {
			code = http.StatusBadRequest
			outcome = "invalid"
		}
		http.Error(w, err.Error(), code)
		return
	}
	more := len(rows) > limit
	if more {
		rows = rows[:limit]
	}
	next := cursor
	if len(rows) > 0 {
		next = rows[len(rows)-1].Sequence
	}
	receipts, err := h.syncRepo.Receipts(r.Context(), room)
	if err != nil {
		http.Error(w, "receipt store unavailable", http.StatusServiceUnavailable)
		return
	}
	own := repository.Receipt{UserID: auth.ClaimsFromContext(r.Context()).UserID}
	for _, receipt := range receipts {
		if receipt.UserID == own.UserID {
			own = receipt
		}
	}
	unread, _, unreadErr := repo.AfterSequence(r.Context(), room, own.ReadSequence, 101)
	if unreadErr != nil && !errors.Is(unreadErr, repository.ErrCursorExpired) {
		http.Error(w, "unread storage unavailable", http.StatusServiceUnavailable)
		return
	}
	count := 0
	for _, m := range unread {
		if m.SenderID != own.UserID {
			count++
		}
	}
	outcome = "success"
	metrics.SyncLag.Observe(float64(head - next))
	respond(w, map[string]any{"messages": rows, "next_cursor": strconv.FormatInt(next, 10), "head_cursor": strconv.FormatInt(head, 10), "has_more": more, "receipt": own, "unread_count": count, "unread_count_is_lower_bound": len(unread) == 101 || unreadErr != nil, "unread_state_expired": errors.Is(unreadErr, repository.ErrCursorExpired)})
}
