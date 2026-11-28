package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/httpx"
	"github.com/megachat/megachat/internal/common/intauth"
)

// PresenceClient publishes online/offline status to presence-service so the
// global online-user count and per-user status reflect live WebSocket sessions.
type PresenceClient interface {
	SetStatus(ctx context.Context, userID, deviceID, status string) error
}

type presenceHTTPClient struct {
	baseURL   string
	http      httpx.Doer
	authToken string
	log       zerolog.Logger
}

// NewPresenceClient constructs a client. authToken is sent as the
// X-Internal-Token header; pass "" in dev when the server has no secret.
// The underlying Doer retries transient failures and has a circuit breaker
// scoped to presence-service so a flapping backend can't stall WS handlers.
func NewPresenceClient(baseURL, authToken string, log zerolog.Logger) PresenceClient {
	return &presenceHTTPClient{
		baseURL:   baseURL,
		http:      httpx.New(httpx.Config{Name: "presence-client"}),
		authToken: authToken,
		log:       log,
	}
}

func (c *presenceHTTPClient) SetStatus(ctx context.Context, userID, deviceID, status string) error {
	body, err := json.Marshal(map[string]string{
		"user_id":   userID,
		"device_id": deviceID,
		"status":    status,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/presence/update", bytes.NewReader(body))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	if c.authToken != "" {
		req.Header.Set(intauth.HeaderName, c.authToken)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}

	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("presence-service POST /presence/update: status %d", resp.StatusCode)
	}

	return nil
}
