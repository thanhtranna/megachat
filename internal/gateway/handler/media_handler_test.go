package handler

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/megachat/megachat/internal/common/auth"
	"github.com/minio/minio-go/v7"
)

type mediaStoreStub struct {
	puts int
	room string
}

func (s *mediaStoreStub) Put(_ context.Context, _, _ string, body io.Reader, size int64, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
	s.puts++
	s.room = opts.UserMetadata["Room-Id"]
	return minio.UploadInfo{Size: size}, nil
}

func (s *mediaStoreStub) Get(context.Context, string, string) (io.ReadCloser, minio.ObjectInfo, error) {
	return io.NopCloser(strings.NewReader("hello")), minio.ObjectInfo{Size: 5, ContentType: "text/html", UserMetadata: map[string]string{"Room-Id": s.room}}, nil
}

func TestMediaUploadAuthorizationAndRoomMetadata(t *testing.T) {
	a := auth.NewService("secret", time.Hour, 24*time.Hour)
	pair, _ := a.GenerateTokenPair("u1", "Alice")
	for _, tc := range []struct {
		name, token, room string
		allowed           bool
		status            int
	}{{"anonymous", "", "r1", true, 401}, {"refresh", pair.RefreshToken, "r1", true, 401}, {"no room", pair.AccessToken, "", true, 403}, {"outsider", pair.AccessToken, "r1", false, 403}, {"member", pair.AccessToken, "r1", true, 200}} {
		t.Run(tc.name, func(t *testing.T) {
			store := &mediaStoreStub{}
			h := &MediaHandler{store: store, members: &membershipStub{allowed: tc.allowed}}
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			file, _ := form.CreateFormFile("file", "test.txt")
			if _, err := file.Write([]byte("hello")); err != nil {
				t.Fatal(err)
			}
			if err := form.Close(); err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("POST", "/api/v1/upload?room_id="+tc.room, &body)
			req.Header.Set("Content-Type", form.FormDataContentType())
			req.Header.Set("Authorization", "Bearer "+tc.token)
			rec := httptest.NewRecorder()
			a.Middleware(http.HandlerFunc(h.ServeUpload)).ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("%d: %s", rec.Code, rec.Body.String())
			}
			if tc.status == 200 {
				if store.puts != 1 || store.room != "r1" {
					t.Fatal("room metadata missing")
				}
			} else if store.puts != 0 {
				t.Fatal("unauthorized upload")
			}
		})
	}
}

func TestMediaDownloadChecksMembershipAndDisablesPublicCaching(t *testing.T) {
	a := auth.NewService("secret", time.Hour, time.Hour)
	pair, _ := a.GenerateTokenPair("u1", "Alice")
	for _, tc := range []struct {
		name, room string
		allowed    bool
		status     int
	}{{"member", "r1", true, 200}, {"outsider", "r1", false, 403}, {"legacy unscoped", "", true, 403}} {
		t.Run(tc.name, func(t *testing.T) {
			h := &MediaHandler{store: &mediaStoreStub{room: tc.room}, members: &membershipStub{allowed: tc.allowed}}
			mux := http.NewServeMux()
			mux.Handle("GET /media/{id}/{name}", a.Middleware(http.HandlerFunc(h.ServeMedia)))
			req := httptest.NewRequest("GET", "/media/id/file.txt", nil)
			req.Header.Set("Authorization", "Bearer "+pair.AccessToken)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("got %d", rec.Code)
			}

			if tc.status == 200 && (rec.Body.String() != "hello" || rec.Header().Get("Cache-Control") != "private, no-store" || rec.Header().Get("Content-Disposition") != "attachment") {
				t.Fatal("unsafe media response")
			}
		})
	}
}
