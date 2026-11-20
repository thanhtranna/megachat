package handler

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRoomBodyBounds(t *testing.T) {
	for _, body := range []string{`{} {}`, `{"name":"` + strings.Repeat("x", 65536) + `"}`, `null trailing`} {
		var req createRoomRequest
		if err := decodeRoomRequest(httptest.NewRecorder(), httptest.NewRequest("POST", "/", strings.NewReader(body)), &req); err == nil {
			t.Fatal("accepted invalid body")
		}
	}
}
