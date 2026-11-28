package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/httpx"
	"github.com/megachat/megachat/internal/common/intauth"
)

// RoomMembershipClient checks durable membership; subscribing never grants access.
type RoomMembershipClient interface {
	CanAccess(ctx context.Context, roomID, userID string) (bool, error)
}

type chatHTTPClient struct {
	baseURL   string
	http      httpx.Doer
	authToken string
	log       zerolog.Logger
}

// NewChatMembershipClient constructs a client. authToken is sent as the
// X-Internal-Token header; pass "" in dev when the server has no secret.
// The underlying Doer retries transient failures and has a circuit breaker
// scoped to chat-service membership calls.
func NewChatMembershipClient(baseURL, authToken string, log zerolog.Logger) RoomMembershipClient {
	return &chatHTTPClient{
		baseURL:   baseURL,
		http:      httpx.New(httpx.Config{Name: "chat-membership-client"}),
		authToken: authToken,
		log:       log,
	}
}

func (c *chatHTTPClient) CanAccess(ctx context.Context, roomID, userID string) (bool, error) {
	endpoint := fmt.Sprintf("%s/internal/rooms/%s/members/%s", c.baseURL, url.PathEscape(roomID), url.PathEscape(userID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, err
	}

	req.Header.Set(intauth.HeaderName, c.authToken)
	resp, err := c.http.Do(req)
	if err != nil {
		return false, err
	}
	// Drain (bounded) before close so the keep-alive connection returns to the
	// pool; non-204 responses carry a small error body. This check runs on the
	// WebSocket hot path, so connection reuse matters.
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound {
		return false, nil
	}

	if resp.StatusCode != http.StatusNoContent {
		return false, fmt.Errorf("chat-service membership: status %d", resp.StatusCode)
	}

	return true, nil
}
