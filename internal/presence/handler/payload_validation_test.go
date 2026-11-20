package handler

import (
	"testing"
)

func TestRequestPayloadValidation(t *testing.T) {
	cases := []struct {
		name    string
		payload interface{ Validate() error }
		valid   bool
	}{
		{"update valid", UpdateRequest{UserID: "alice", Status: "online"}, true},
		{"update invalid status", UpdateRequest{UserID: "alice", Status: "unknown"}, false},
		{"update blank user", UpdateRequest{UserID: " ", Status: "online"}, false},
		{"bulk valid", BulkRequest{UserIDs: []string{"alice"}}, true},
		{"bulk empty", BulkRequest{}, false},
		{"bulk blank id", BulkRequest{UserIDs: []string{"alice", " "}}, false},
		{"bulk too large", BulkRequest{UserIDs: make([]string, 1001)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.payload.Validate(); (err == nil) != tc.valid {
				t.Fatalf("Validate() = %v, want valid=%v", err, tc.valid)
			}
		})
	}
}
