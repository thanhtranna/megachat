package handler

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/megachat/megachat/internal/common/auth"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/oklog/ulid/v2"
	"github.com/rs/zerolog"
)

const maxUploadSize = 50 << 20 // 50 MB

// MediaConfig holds MinIO connection parameters read from environment variables.
type MediaConfig struct {
	Endpoint  string // MINIO_ENDPOINT  (default: localhost:9000)
	AccessKey string // MINIO_ACCESS_KEY (default: megachat)
	SecretKey string // MINIO_SECRET_KEY (default: megachat123)
	Bucket    string // MINIO_BUCKET     (default: megachat-media)
	UseSSL    bool   // MINIO_USE_SSL    (default: false)
}

// MediaHandler uploads files to MinIO and proxies GETs back through the gateway.
type MediaHandler struct {
	store   mediaStore
	members RoomMembershipClient
	bucket  string
	log     zerolog.Logger
}

// NewMediaHandler connects to MinIO, ensures the bucket exists, and returns a handler.
func NewMediaHandler(cfg MediaConfig, members RoomMembershipClient, log zerolog.Logger) (*MediaHandler, error) {
	mc, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("minio client: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	exists, err := mc.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("minio bucket check: %w", err)
	}
	if !exists {
		if err := mc.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{}); err != nil {
			return nil, fmt.Errorf("minio make bucket: %w", err)
		}
		log.Info().Str("bucket", cfg.Bucket).Msg("media: created bucket")
	}

	log.Info().Str("endpoint", cfg.Endpoint).Str("bucket", cfg.Bucket).Msg("media: minio ready")
	return &MediaHandler{store: minioMediaStore{mc}, members: members, bucket: cfg.Bucket, log: log}, nil
}

// ServeUpload handles POST /api/v1/upload (multipart field: "file").
// Returns: {"url":"/api/v1/media/{id}/{filename}","name":"...","mime_type":"...","size":N}
func (h *MediaHandler) ServeUpload(w http.ResponseWriter, r *http.Request) {
	roomID := r.URL.Query().Get("room_id")
	if !h.authorizeMedia(w, r, roomID) {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadSize)
	if err := r.ParseMultipartForm(10 << 20); err != nil {
		http.Error(w, `{"error":"file too large or bad request"}`, http.StatusBadRequest)
		return
	}

	defer func() { _ = r.MultipartForm.RemoveAll() }()

	file, header, err := r.FormFile("file")
	if err != nil {
		http.Error(w, `{"error":"field 'file' is required"}`, http.StatusBadRequest)
		return
	}
	defer func() { _ = file.Close() }()

	name := filepath.Base(header.Filename)
	if name == "" || name == "." {
		name = "upload"
	}

	mimeType := header.Header.Get("Content-Type")
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}

	id := ulid.MustNew(ulid.Timestamp(time.Now()), rand.Reader).String()
	objectKey := id + "/" + name

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	info, err := h.store.Put(ctx, h.bucket, objectKey, file, header.Size, minio.PutObjectOptions{
		ContentType: mimeType, UserMetadata: map[string]string{"Room-Id": roomID},
	})
	if err != nil {
		h.log.Error().Err(err).Str("object", objectKey).Msg("media: minio put failed")
		http.Error(w, `{"error":"storage error"}`, http.StatusInternalServerError)
		return
	}

	mediaURL := "/api/v1/media/" + objectKey
	h.log.Info().Str("url", mediaURL).Int64("size", info.Size).Str("mime", mimeType).Msg("media uploaded")

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"url":       mediaURL,
		"name":      name,
		"mime_type": mimeType,
		"size":      info.Size,
	})
}

// ServeMedia handles GET /api/v1/media/{id}/{name}.
// Proxies the object from MinIO so the browser never talks directly to MinIO.
func (h *MediaHandler) ServeMedia(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	name := filepath.Base(r.PathValue("name"))
	if id == "" || name == "" || name == "." || strings.Contains(id, "..") {
		http.NotFound(w, r)
		return
	}

	objectKey := id + "/" + name

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	obj, stat, err := h.store.Get(ctx, h.bucket, objectKey)
	if err != nil {
		h.log.Error().Err(err).Str("object", objectKey).Msg("media: minio get failed")
		http.NotFound(w, r)
		return
	}
	defer func() { _ = obj.Close() }()

	roomID := ""
	for key, value := range stat.UserMetadata {
		if strings.EqualFold(key, "Room-Id") {
			roomID = value
		}
	}

	if !h.authorizeMedia(w, r, roomID) {
		return
	}

	w.Header().Set("Content-Type", stat.ContentType)
	w.Header().Set("Content-Length", fmt.Sprintf("%d", stat.Size))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Disposition", "attachment")
	if _, err := io.Copy(w, obj); err != nil {
		h.log.Debug().Err(err).Msg("media response interrupted")
	}
}

func (h *MediaHandler) authorizeMedia(w http.ResponseWriter, r *http.Request, roomID string) bool {
	claims := auth.ClaimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	if roomID == "" {
		http.Error(w, "room_id required", http.StatusForbidden)
		return false
	}
	if h.members == nil {
		http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
		return false
	}
	allowed, err := h.members.CanAccess(r.Context(), roomID, claims.UserID)
	if err != nil {
		http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
		return false
	}
	if !allowed {
		http.Error(w, "forbidden", http.StatusForbidden)
		return false
	}

	return true
}

type mediaStore interface {
	Put(context.Context, string, string, io.Reader, int64, minio.PutObjectOptions) (minio.UploadInfo, error)
	Get(context.Context, string, string) (io.ReadCloser, minio.ObjectInfo, error)
}

type minioMediaStore struct{ mc *minio.Client }

func (s minioMediaStore) Put(ctx context.Context, bucket, key string, body io.Reader, size int64, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
	return s.mc.PutObject(ctx, bucket, key, body, size, opts)
}

func (s minioMediaStore) Get(ctx context.Context, bucket, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	obj, err := s.mc.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}

	stat, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		return nil, stat, err
	}

	return obj, stat, nil
}
