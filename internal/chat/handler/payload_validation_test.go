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
		{"room valid", &createRoomRequest{Name: " Room ", CreatedBy: "alice"}, true},
		{"room blank", &createRoomRequest{CreatedBy: "alice"}, false},
		{"direct missing member", &createRoomRequest{Name: "DM", Type: "direct", CreatedBy: "alice"}, false},
		{"receipt valid", receiptRequest{Kind: "read", MessageID: "01ARZ3NDEKTSV4RRFFQ69G5FAV"}, true},
		{"receipt invalid kind", receiptRequest{Kind: "unknown", MessageID: "01ARZ3NDEKTSV4RRFFQ69G5FAV"}, false},
		{"receipt missing id", receiptRequest{Kind: "delivered"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.payload.Validate(); (err == nil) != tc.valid {
				t.Fatalf("Validate() = %v, want valid=%v", err, tc.valid)
			}
		})
	}
}
