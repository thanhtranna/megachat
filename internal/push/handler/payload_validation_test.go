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
		{"delivery valid", DeliverRequest{MessageID: "m", RoomID: "r", RecipientIDs: []string{"u"}}, true},
		{"delivery priority valid", DeliverRequest{MessageID: "m", RoomID: "r", RecipientIDs: []string{"u"}, Priority: "urgent"}, true},
		{"delivery invalid priority", DeliverRequest{MessageID: "m", RoomID: "r", RecipientIDs: []string{"u"}, Priority: "unknown"}, false},
		{"delivery blank recipient", DeliverRequest{MessageID: "m", RoomID: "r", RecipientIDs: []string{" "}}, false},
		{"delivery empty", DeliverRequest{}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.payload.Validate(); (err == nil) != tc.valid {
				t.Fatalf("Validate() = %v, want valid=%v", err, tc.valid)
			}
		})
	}
}
