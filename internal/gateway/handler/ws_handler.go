package handler

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/megachat/megachat/internal/common/tracing"
	"go.opentelemetry.io/otel/trace"

	"github.com/gorilla/websocket"
	"github.com/oklog/ulid/v2"
	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/auth"
	"github.com/megachat/megachat/internal/common/backpressure"
	"github.com/megachat/megachat/internal/common/metrics"
	"github.com/megachat/megachat/internal/gateway/ws"
)

// ClientMessage is the envelope for all client-to-server messages.
type ClientMessage struct {
	Type    string          `json:"type"` // send_message, join_room, leave_room, typing, ping
	Payload json.RawMessage `json:"payload"`
}

func (msg ClientMessage) Validate() error {
	switch msg.Type {
	case "send_message", "join_room", "leave_room", "typing", "ping":
		return nil
	default:
		return errors.New("unrecognized message type: " + msg.Type)
	}
}

// ServerMessage is the envelope for all server-to-client messages.
type ServerMessage struct {
	Type    string      `json:"type"` // message, presence, ack, error
	Payload interface{} `json:"payload"`
}

type WSHandler struct {
	hub        *ws.Hub
	auth       *auth.Service
	gate       *backpressure.Gate
	identities IdentityStore
	publisher  MessagePublisher
	members    RoomMembershipClient
	presence   PresenceClient
	log        zerolog.Logger
	upgrader   websocket.Upgrader

	presenceWG     sync.WaitGroup
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
}

// WSHandlerOptions tunes runtime behavior. Zero values use safe defaults.
type WSHandlerOptions struct {
	Gate           *backpressure.Gate
	Identities     IdentityStore
	AllowedOrigins []string // empty/nil disallows cross-origin (same-host only); contains "*" allows all (dev)
}

// MessagePublisher abstracts NATS publishing for testability.
type MessagePublisher interface {
	PublishMessage(ctx context.Context, roomID string, data []byte) error
}

func NewWSHandler(hub *ws.Hub, authSvc *auth.Service, pub MessagePublisher, members RoomMembershipClient, presence PresenceClient, log zerolog.Logger, opts WSHandlerOptions) *WSHandler {
	checkOrigin := buildOriginChecker(opts.AllowedOrigins, log)

	if opts.Gate == nil {
		opts.Gate = backpressure.New(256, 10000)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &WSHandler{
		hub:            hub,
		gate:           opts.Gate,
		identities:     opts.Identities,
		auth:           authSvc,
		publisher:      pub,
		members:        members,
		presence:       presence,
		log:            log,
		shutdownCtx:    ctx,
		shutdownCancel: cancel,
		upgrader: websocket.Upgrader{
			ReadBufferSize:   4096,
			WriteBufferSize:  4096,
			CheckOrigin:      checkOrigin,
			HandshakeTimeout: 5 * time.Second,
		},
	}

	return h
}

// buildOriginChecker returns a CheckOrigin func enforcing the allowlist.
// Empty list ⇒ same-host only. "*" ⇒ allow all (dev). Otherwise exact host:scheme match.
func buildOriginChecker(allowed []string, log zerolog.Logger) func(*http.Request) bool {
	allowAll := false
	hosts := make(map[string]struct{}, len(allowed))

	for _, o := range allowed {
		o = strings.TrimSpace(o)
		if o == "*" {
			allowAll = true
			continue
		}

		if u, err := url.Parse(o); err == nil && u.Host != "" {
			hosts[strings.ToLower(u.Scheme+"://"+u.Host)] = struct{}{}
		}
	}

	return func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" {
			return true // non-browser client
		}

		if allowAll {
			return true
		}

		u, err := url.Parse(origin)
		if err != nil || u.Host == "" {
			log.Debug().Str("origin", origin).Msg("ws origin rejected: unparseable")
			return false
		}

		key := strings.ToLower(u.Scheme + "://" + u.Host)
		if _, ok := hosts[key]; ok {
			return true
		}

		// Same-host fallback: allow if Origin host matches request host.
		if strings.EqualFold(u.Host, r.Host) {
			return true
		}

		log.Debug().Str("origin", origin).Str("host", r.Host).Msg("ws origin rejected")
		return false
	}
}

// Shutdown cancels authorization requests and waits for presence loops.
// Safe to call once after http.Server.Shutdown.
func (h *WSHandler) Shutdown(ctx context.Context) {
	h.shutdownCancel()

	done := make(chan struct{})
	go func() {
		h.presenceWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		h.log.Warn().Msg("ws handler shutdown timed out waiting for workers")
	}
}

func (h *WSHandler) authorizeRoom(conn *ws.Connection, roomID string) bool {
	return h.authorizeRoomContext(h.shutdownCtx, conn, roomID)
}

func (h *WSHandler) authorizeRoomContext(parent context.Context, conn *ws.Connection, roomID string) bool {
	if h.members == nil {
		h.sendError(conn, "unavailable", "room authorization unavailable")
		return false
	}

	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	allowed, err := h.members.CanAccess(ctx, roomID, conn.UserID)
	if err != nil {
		h.sendError(conn, "unavailable", "room authorization unavailable")
		return false
	}

	if !allowed {
		h.sendError(conn, "forbidden", "room membership required")
	}

	return allowed
}

// ServeWS handles the WebSocket upgrade and manages the connection lifecycle.
func (h *WSHandler) ServeWS(w http.ResponseWriter, r *http.Request) {
	// Extract and validate JWT from query param or header
	token := r.URL.Query().Get("token")
	if token == "" {
		token = r.Header.Get("Authorization")
		if len(token) > 7 && token[:7] == "Bearer " {
			token = token[7:]
		}
	}

	claims, err := h.auth.ValidateToken(token)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		metrics.ConnectionsTotal.WithLabelValues("rejected").Inc()
		return
	}

	// Upgrade to WebSocket
	wsConn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.log.Error().Err(err).Msg("websocket upgrade failed")
		return
	}

	// Create connection
	connID := ulid.MustNew(ulid.Timestamp(time.Now()), rand.Reader).String()
	conn := ws.NewConnection(connID, claims.UserID, claims.Username, r.Header.Get("X-Device-ID"))

	conn.TraceParent = trace.SpanContextFromContext(r.Context())
	conn.AccessToken = token
	h.hub.Register(conn)

	// Announce online to presence-service + keep heartbeat alive while connected.
	if h.presence != nil {
		h.presenceWG.Add(1)
		go func() {
			defer h.presenceWG.Done()
			h.presenceLoop(conn)
		}()
	}

	// Start read and write pumps
	go h.writePump(wsConn, conn)
	go h.readPump(wsConn, conn)
}

// presenceLoop emits an initial "online" status on connect, re-sends it every
// 60s (presence Redis TTL is 90s), and flips to "offline" when the connection
// is closed via hub.Unregister (which closes conn.Done()).
func (h *WSHandler) presenceLoop(conn *ws.Connection) {
	setStatus := func(status string) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := h.presence.SetStatus(ctx, conn.UserID, conn.DeviceID, status); err != nil {
			h.log.Debug().Err(err).Str("user_id", conn.UserID).Str("status", status).Msg("presence update failed")
		}
	}

	setStatus("online")

	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-conn.Done():
			setStatus("offline")
			return
		case <-h.shutdownCtx.Done():
			setStatus("offline")
			return
		case <-ticker.C:
			setStatus("online")
		}
	}
}

// readPump reads messages from the WebSocket and processes them.
func (h *WSHandler) readPump(wsConn *websocket.Conn, conn *ws.Connection) {
	defer func() {
		h.hub.Unregister(conn)
		_ = wsConn.Close()
	}()

	wsConn.SetReadLimit(65536) // 64KB max message size
	_ = wsConn.SetReadDeadline(time.Now().Add(60 * time.Second))
	wsConn.SetPongHandler(func(string) error {
		_ = wsConn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, data, err := wsConn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				h.log.Debug().Err(err).Str("conn_id", conn.ID).Msg("ws read error")
			}
			return
		}

		var msg ClientMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			h.sendError(conn, "invalid_message", "malformed JSON")
			continue
		}

		if _, err := h.auth.ValidateToken(conn.AccessToken); err != nil {
			return
		}
		h.handleMessage(conn, &msg)
	}
}

// writePump writes messages from the send channel to the WebSocket.
func (h *WSHandler) writePump(wsConn *websocket.Conn, conn *ws.Connection) {
	ticker := time.NewTicker(30 * time.Second) // Ping interval
	defer func() {
		ticker.Stop()
		_ = wsConn.Close()
	}()

	for {
		select {
		case data, ok := <-conn.Send:
			if !ok {
				_ = wsConn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			_ = wsConn.SetWriteDeadline(time.Now().Add(10 * time.Second))

			w, err := wsConn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			if _, err := w.Write(data); err != nil {
				_ = w.Close()
				return
			}

			// Batch: drain queued messages into same write
			n := len(conn.Send)
			for i := 0; i < n; i++ {
				if _, err := w.Write([]byte{'\n'}); err != nil {
					_ = w.Close()
					return
				}
				if _, err := w.Write(<-conn.Send); err != nil {
					_ = w.Close()
					return
				}
			}

			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			if _, err := h.auth.ValidateToken(conn.AccessToken); err != nil {
				return
			}
			_ = wsConn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := wsConn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (h *WSHandler) handleMessage(conn *ws.Connection, msg *ClientMessage) {
	start := time.Now()
	if err := msg.Validate(); err != nil {
		h.sendError(conn, "unknown_type", err.Error())
		return
	}

	switch msg.Type {
	case "send_message":
		h.handleSendMessage(conn, msg.Payload)
	case "join_room":
		h.handleJoinRoom(conn, msg.Payload)
	case "leave_room":
		h.handleLeaveRoom(conn, msg.Payload)
	case "typing":
		h.handleTyping(conn, msg.Payload)
	case "ping":
		h.sendJSON(conn, &ServerMessage{Type: "pong", Payload: nil})
	default:
		h.sendError(conn, "unknown_type", "unrecognized message type: "+msg.Type)
	}

	metrics.MessageLatency.WithLabelValues("gateway").Observe(time.Since(start).Seconds())
}

type SendMessagePayload struct {
	MsgID   string `json:"msg_id,omitempty"`
	RoomID  string `json:"room_id"`
	Content string `json:"content"`
	Type    string `json:"type"`
	ReplyTo string `json:"reply_to,omitempty"`
}

func (p SendMessagePayload) Validate() error {
	if strings.TrimSpace(p.RoomID) == "" || strings.TrimSpace(p.Content) == "" {
		return errors.New("room_id and content are required")
	}
	if len(p.MsgID) > 128 {
		return errors.New("msg_id must be at most 128 bytes")
	}
	return nil
}

func (h *WSHandler) handleSendMessage(conn *ws.Connection, payload json.RawMessage) {
	messageCtx, span := tracing.Start(trace.ContextWithSpanContext(h.shutdownCtx, conn.TraceParent), "websocket send", trace.SpanKindInternal)
	defer span.End()
	release, err := h.gate.Admit()
	if err != nil {
		h.sendJSON(conn, &ServerMessage{Type: "error", Payload: map[string]any{"code": "overloaded", "message": err.Error(), "retry_after_ms": 1000}})
		return
	}
	defer release()
	var p SendMessagePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		h.sendError(conn, "invalid_payload", "cannot parse send_message payload")
		return
	}

	if err := p.Validate(); err != nil {
		h.sendError(conn, "validation", err.Error())
		return
	}

	if !h.authorizeRoomContext(messageCtx, conn, p.RoomID) {
		return
	}
	if h.publisher == nil {
		h.sendError(conn, "unavailable", "message service unavailable")
		return
	}

	// Create message with ULID for time-ordered ID
	msgID := ulid.MustNew(ulid.Timestamp(time.Now()), rand.Reader).String()
	now := time.Now().UnixMilli()

	identity := MessageIdentity{ID: msgID, Timestamp: now, Fingerprint: fingerprint(p)}
	if p.MsgID != "" {
		if h.identities == nil {
			h.sendError(conn, "unavailable", "retry-safe sending unavailable")
			return
		}
		ctx, cancel := context.WithTimeout(messageCtx, 3*time.Second)
		saved, err := h.identities.Reserve(ctx, conn.UserID, p.RoomID, p.MsgID, identity)
		cancel()
		if err != nil {
			code := "unavailable"
			if errors.Is(err, ErrMessageConflict) {
				code = "idempotency_conflict"
			}
			h.sendError(conn, code, "could not reserve message identity")
			return
		}
		identity = saved
		msgID = saved.ID
		now = saved.Timestamp
	}
	chatMsg := map[string]interface{}{
		"msg_id":       msgID,
		"room_id":      p.RoomID,
		"sender_id":    conn.UserID,
		"type":         p.Type,
		"content":      p.Content,
		"timestamp_ms": now,
		"reply_to":     p.ReplyTo,
	}

	data, _ := json.Marshal(chatMsg)

	// Publish to NATS for processing by chat-service
	if !identity.Accepted {
		ctx, cancel := context.WithTimeout(messageCtx, 3*time.Second)
		defer cancel()

		if err := h.publisher.PublishMessage(ctx, p.RoomID, data); err != nil {
			h.log.Error().Err(err).Str("room_id", p.RoomID).Msg("failed to publish message")
			h.sendError(conn, "publish_failed", "message could not be delivered")
			metrics.NATSPublishErrors.Inc()
			return
		}
	}

	if p.MsgID != "" && !identity.Accepted {
		ctx, cancel := context.WithTimeout(messageCtx, 3*time.Second)
		err := h.identities.Accept(ctx, conn.UserID, p.RoomID, p.MsgID, identity)
		cancel()
		if err != nil {
			h.sendError(conn, "unavailable", "message accepted; retry with the same msg_id")
			return
		}
	}
	metrics.MessagesReceived.WithLabelValues("text").Inc()

	// Send ACK to sender — echo client_msg_id so the UI can remap its optimistic bubble.
	h.sendJSON(conn, &ServerMessage{
		Type: "ack",
		Payload: map[string]interface{}{
			"message_id":    msgID,
			"state":         "accepted",
			"client_msg_id": p.MsgID,
			"timestamp_ms":  now,
		},
	})
}

type RoomPayload struct {
	RoomID string `json:"room_id"`
}

func (p RoomPayload) Validate() error {
	if strings.TrimSpace(p.RoomID) == "" {
		return errors.New("room_id is required")
	}
	return nil
}

func (h *WSHandler) handleJoinRoom(conn *ws.Connection, payload json.RawMessage) {
	var p RoomPayload
	if err := json.Unmarshal(payload, &p); err != nil || p.Validate() != nil {
		h.sendError(conn, "invalid_payload", "room_id is required")
		return
	}
	if !h.authorizeRoom(conn, p.RoomID) {
		return
	}
	if !h.hub.JoinRoom(conn.ID, p.RoomID) {
		h.sendError(conn, "room_limit_exceeded", "maximum rooms per connection reached")
		return
	}

	h.sendJSON(conn, &ServerMessage{Type: "joined", Payload: map[string]string{"room_id": p.RoomID}})

	// Notify other members already in the room.
	notify, _ := json.Marshal(&ServerMessage{
		Type: "member_joined",
		Payload: map[string]any{
			"room_id":  p.RoomID,
			"user_id":  conn.UserID,
			"username": conn.Username,
		},
	})
	h.hub.BroadcastToRoom(p.RoomID, notify, conn.ID)
}

func (h *WSHandler) handleLeaveRoom(conn *ws.Connection, payload json.RawMessage) {
	var p RoomPayload
	if err := json.Unmarshal(payload, &p); err != nil || p.Validate() != nil {
		h.sendError(conn, "invalid_payload", "room_id is required")
		return
	}

	// Broadcast BEFORE leaving so the leaver isn't filtered from receipt by other pods.
	notify, _ := json.Marshal(&ServerMessage{
		Type: "member_left",
		Payload: map[string]any{
			"room_id":  p.RoomID,
			"user_id":  conn.UserID,
			"username": conn.Username,
		},
	})
	h.hub.BroadcastToRoom(p.RoomID, notify, conn.ID)

	h.hub.LeaveRoom(conn.ID, p.RoomID)

	h.sendJSON(conn, &ServerMessage{Type: "left", Payload: map[string]string{"room_id": p.RoomID}})
}

type TypingPayload struct {
	RoomID string `json:"room_id"`
	Active bool   `json:"active"`
}

func (p TypingPayload) Validate() error {
	return (RoomPayload{RoomID: p.RoomID}).Validate()
}

func (h *WSHandler) handleTyping(conn *ws.Connection, payload json.RawMessage) {
	var p TypingPayload
	if err := json.Unmarshal(payload, &p); err != nil || p.Validate() != nil {
		return // Typing is best-effort, don't error
	}

	if !h.authorizeRoom(conn, p.RoomID) {
		return
	}
	data, _ := json.Marshal(&ServerMessage{
		Type: "typing",
		Payload: map[string]any{
			"user_id":  conn.UserID,
			"username": conn.Username,
			"room_id":  p.RoomID,
			"active":   p.Active,
		},
	})

	h.hub.BroadcastToRoom(p.RoomID, data, conn.ID)
}

func (h *WSHandler) sendJSON(conn *ws.Connection, msg *ServerMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	if !conn.TrySend(data) {
		metrics.SlowConsumerDrops.WithLabelValues("direct").Inc()
	}
}

func (h *WSHandler) sendError(conn *ws.Connection, code, message string) {
	h.sendJSON(conn, &ServerMessage{
		Type: "error",
		Payload: map[string]string{
			"code":    code,
			"message": message,
		},
	})
}
