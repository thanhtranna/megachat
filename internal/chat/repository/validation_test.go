package repository

import (
	"errors"
	"fmt"
	"testing"
)

func TestNormalizeRoomRules(t *testing.T) {
	name, kind, members, err := NormalizeRoom("  Team  ", "", "alice", []string{"bob", "alice", " bob "})
	if err != nil || name != "Team" || kind != "group" || len(members) != 2 {
		t.Fatalf("%q %q %v %v", name, kind, members, err)
	}
	for _, tc := range []struct {
		name, kind string
		members    []string
	}{{" ", "group", nil}, {"ok", "invalid", nil}, {"ok", "direct", nil}, {"ok", "direct", []string{"bob", "carol"}}, {"ok", "group", []string{"bad.id"}}} {
		if _, _, _, err := NormalizeRoom(tc.name, tc.kind, "alice", tc.members); !errors.Is(err, ErrValidation) {
			t.Fatalf("accepted %+v: %v", tc, err)
		}
	}
	members = nil
	for i := 0; i < 255; i++ {
		members = append(members, fmt.Sprintf("u%d", i))
	}
	_, _, members, err = NormalizeRoom("full", "group", "alice", members)
	if err != nil {
		t.Fatal(err)
	}
	room := &Room{Type: "group", CreatedBy: "alice", MemberIDs: members}
	if ValidateMemberChange(room, "extra", true) == nil {
		t.Fatal("capacity bypass")
	}
	if err := ValidateMemberChange(room, "alice", true); err != nil {
		t.Fatal(err)
	}
	if ValidateMemberChange(room, "alice", false) == nil {
		t.Fatal("removed owner")
	}
	room.Type = "direct"
	if ValidateMemberChange(room, "bob", true) == nil {
		t.Fatal("changed direct room")
	}
}
