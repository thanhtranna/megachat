package handler

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"github.com/oklog/ulid/v2"
	"github.com/rs/zerolog"
	"golang.org/x/crypto/bcrypt"

	"github.com/megachat/megachat/internal/common/auth"
)

type AuthHandler struct {
	limiter     AuthAttemptLimiter
	bcryptSlots chan struct{}
	clientIP    func(*http.Request) string
	store       userStore
	now         func() time.Time
	auth        *auth.Service
	bcrypt      int
	log         zerolog.Logger
}

func NewAuthHandler(db *gocql.Session, authSvc *auth.Service, bcryptCost int, log zerolog.Logger) *AuthHandler {
	return &AuthHandler{bcryptSlots: make(chan struct{}, 8), store: scyllaUserStore{db}, now: time.Now, auth: authSvc, bcrypt: bcryptCost, log: log}
}

type registerRequest struct {
	Username    string `json:"username"`
	Password    string `json:"password"`
	DisplayName string `json:"display_name"`
}

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (req *registerRequest) Validate() error {
	req.Username = strings.TrimSpace(req.Username)
	if req.Username == "" || req.Password == "" {
		return errors.New("username and password are required")
	}
	if len(req.Password) < 8 || len(req.Password) > 72 {
		return errors.New("password must be between 8 and 72 bytes")
	}

	return nil
}

func (req *loginRequest) Validate() error {
	req.Username = strings.TrimSpace(req.Username)
	if req.Username == "" || req.Password == "" {
		return errors.New("username and password are required")
	}

	return nil
}

func (h *AuthHandler) Register(w http.ResponseWriter, r *http.Request) {
	if !h.allowAttempt(w, r, "ip", "") {
		return
	}
	var req registerRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}
	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "validation", err.Error())
		return
	}

	if !h.allowAttempt(w, r, "account", req.Username) {
		return
	}

	release, ok := h.reserveBcrypt(w)
	if !ok {
		return
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), h.bcrypt)
	release()
	if err != nil {
		h.log.Error().Err(err).Msg("register: bcrypt")
		writeError(w, http.StatusInternalServerError, "server_error", "could not process password")
		return
	}

	userID := ulid.MustNew(ulid.Timestamp(h.now()), rand.Reader).String()
	displayName := req.DisplayName
	if displayName == "" {
		displayName = req.Username
	}
	now := h.now().UnixMilli()

	user := &userRecord{ID: userID, Username: req.Username, DisplayName: displayName, PasswordHash: string(hash), CreatedAt: now}
	created, err := h.store.Create(r.Context(), user)
	if err != nil {
		h.log.Error().Err(err).Msg("register: write user")
		writeError(w, http.StatusInternalServerError, "db_error", "failed to create user")
		return
	}
	if !created {
		writeError(w, http.StatusConflict, "username_taken", "username is already taken")
		return
	}

	pair, err := h.auth.NewSession(r.Context(), userID, req.Username, r.Header.Get("X-Device-ID"))
	if err != nil {
		h.log.Error().Err(err).Msg("register: generate token")
		writeError(w, http.StatusInternalServerError, "server_error", "user created but token generation failed")
		return
	}

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"user_id":       userID,
		"username":      req.Username,
		"display_name":  displayName,
		"access_token":  pair.AccessToken,
		"refresh_token": pair.RefreshToken,
		"expires_at":    pair.ExpiresAt,
	})
}

func (h *AuthHandler) Login(w http.ResponseWriter, r *http.Request) {
	if !h.allowAttempt(w, r, "ip", "") {
		return
	}

	var req loginRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}

	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "validation", err.Error())
		return
	}

	if !h.allowAttempt(w, r, "account", req.Username) {
		return
	}

	user, err := h.store.FindByUsername(r.Context(), req.Username)
	if err != nil {
		if err == gocql.ErrNotFound {
			writeError(w, http.StatusUnauthorized, "invalid_credentials", "invalid username or password")
		} else {
			h.log.Error().Err(err).Msg("login: lookup user")
			writeError(w, http.StatusInternalServerError, "db_error", "login failed")
		}
		return
	}

	release, ok := h.reserveBcrypt(w)
	if !ok {
		return
	}

	compareErr := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(req.Password))
	release()
	if compareErr != nil {
		writeError(w, http.StatusUnauthorized, "invalid_credentials", "invalid username or password")
		return
	}
	userID, displayName := user.ID, user.DisplayName
	if err := h.store.Touch(r.Context(), userID); err != nil {
		h.log.Warn().Err(err).Msg("login: update last seen")
	}

	pair, err := h.auth.NewSession(r.Context(), userID, req.Username, r.Header.Get("X-Device-ID"))
	if err != nil {
		h.log.Error().Err(err).Msg("login: generate token")
		writeError(w, http.StatusInternalServerError, "server_error", "token generation failed")
		return
	}

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"user_id":       userID,
		"username":      req.Username,
		"display_name":  displayName,
		"access_token":  pair.AccessToken,
		"refresh_token": pair.RefreshToken,
		"expires_at":    pair.ExpiresAt,
	})
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "message": message})
}

// userStore keeps HTTP authentication testable without a running database.
type userRecord struct {
	ID, Username, DisplayName, PasswordHash string
	CreatedAt                               int64
}

type userStore interface {
	Create(context.Context, *userRecord) (bool, error)
	FindByUsername(context.Context, string) (*userRecord, error)
	Touch(context.Context, string) error
}

type scyllaUserStore struct{ db *gocql.Session }

func (s scyllaUserStore) Create(ctx context.Context, u *userRecord) (bool, error) {
	// Write the account before publishing the username mapping. Readers must
	// never observe a reserved username whose account has not been written.
	if err := s.db.Query(`INSERT INTO users (user_id, username, display_name, password_hash, created_at, last_seen_ms) VALUES (?, ?, ?, ?, ?, ?)`,
		u.ID, u.Username, u.DisplayName, u.PasswordHash, u.CreatedAt, u.CreatedAt).WithContext(ctx).Exec(); err != nil {
		return false, err
	}
	applied, err := s.db.Query(`INSERT INTO users_by_username (username, user_id) VALUES (?, ?) IF NOT EXISTS`, u.Username, u.ID).
		WithContext(ctx).MapScanCAS(map[string]interface{}{})
	if err != nil {
		// A timeout may mean the reservation committed. Keep the account so that
		// a committed mapping remains usable; never delete on an ambiguous result.
		return false, err
	}
	if !applied {
		if err := s.db.Query(`DELETE FROM users WHERE user_id = ?`, u.ID).WithContext(ctx).Exec(); err != nil {
			return false, err
		}
	}

	return applied, nil
}

func (s scyllaUserStore) FindByUsername(ctx context.Context, username string) (*userRecord, error) {
	u := &userRecord{Username: username}
	if err := s.db.Query(`SELECT user_id FROM users_by_username WHERE username = ?`, username).WithContext(ctx).Scan(&u.ID); err != nil {
		return nil, err
	}

	err := s.db.Query(`SELECT password_hash, display_name FROM users WHERE user_id = ?`, u.ID).WithContext(ctx).Scan(&u.PasswordHash, &u.DisplayName)
	return u, err
}

func (s scyllaUserStore) Touch(ctx context.Context, userID string) error {
	return s.db.Query(`UPDATE users SET last_seen_ms = ? WHERE user_id = ?`, time.Now().UnixMilli(), userID).WithContext(ctx).Exec()
}
