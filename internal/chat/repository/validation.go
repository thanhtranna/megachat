package repository

import (
	"errors"
	"strings"
	"unicode/utf8"
)

const MaxGroupMembers = 256

var ErrValidation = errors.New("invalid room request")

type ValidationError struct{ Message string }

func (e *ValidationError) Error() string { return e.Message }
func (e *ValidationError) Unwrap() error { return ErrValidation }
func invalid(message string) error       { return &ValidationError{Message: message} }
func ValidateID(id string) error {
	if len(id) == 0 || len(id) > 128 {
		return invalid("IDs must contain 1–128 ASCII letters, digits, underscores or hyphens")
	}
	for _, c := range id {
		valid := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
		if !valid {
			return invalid("IDs must contain only ASCII letters, digits, underscores or hyphens")
		}
	}
	return nil
}

// NormalizeRoom validates domain rules for HTTP and non-HTTP callers alike.
func NormalizeRoom(name, kind, owner string, members []string) (string, string, []string, error) {
	name = strings.TrimSpace(name)
	kind = strings.TrimSpace(kind)
	if kind == "" {
		kind = "group"
	}
	if !utf8.ValidString(name) || len(name) == 0 || len(name) > 200 {
		return "", "", nil, invalid("room name must contain 1–200 UTF-8 bytes")
	}
	if kind != "direct" && kind != "group" && kind != "channel" {
		return "", "", nil, invalid("room type must be direct, group or channel")
	}
	if err := ValidateID(owner); err != nil {
		return "", "", nil, err
	}
	seen := map[string]bool{owner: true}
	out := []string{owner}
	for _, id := range members {
		id = strings.TrimSpace(id)
		if err := ValidateID(id); err != nil {
			return "", "", nil, err
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	if kind == "direct" && len(out) != 2 {
		return "", "", nil, invalid("direct rooms require exactly two distinct members including the creator")
	}
	if kind == "group" && len(out) > MaxGroupMembers {
		return "", "", nil, invalid("groups allow at most 256 members including the creator")
	}
	return name, kind, out, nil
}
func ValidateMemberChange(room *Room, user string, add bool) error {
	if err := ValidateID(user); err != nil {
		return err
	}
	if room == nil {
		return invalid("room does not exist")
	}
	if room.Type == "direct" {
		return invalid("direct room membership is fixed")
	}
	if !add && user == room.CreatedBy {
		return invalid("the room owner cannot be removed")
	}
	if add && room.Type == "group" {
		for _, id := range room.MemberIDs {
			if id == user {
				return nil
			}
		}
		if len(room.MemberIDs) >= MaxGroupMembers {
			return invalid("groups allow at most 256 members")
		}
	}
	return nil
}
