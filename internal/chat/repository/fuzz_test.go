package repository

import (
	"sort"
	"strconv"
	"testing"

	"github.com/oklog/ulid/v2"
)

func FuzzCursor(f *testing.F) {
	for _, s := range []string{"", "0", "1", "01", "-1", "9223372036854775807", "9223372036854775808"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		n, err := ParseCursor(s)
		if err == nil && s != "" && strconv.FormatInt(n, 10) != s {
			t.Fatalf("noncanonical cursor accepted %q", s)
		}
	})
}

func FuzzBucket(f *testing.F) {
	f.Add("01ARZ3NDEKTSV4RRFFQ69G5FAV")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		b, err := MessageBucket(s)
		_, parseErr := ulid.ParseStrict(s)
		if (err == nil) != (parseErr == nil) {
			t.Fatal("validation mismatch")
		}
		if err == nil && len(b) < 7 {
			t.Fatal("invalid month")
		}
	})
}

func FuzzHistoryMerge(f *testing.F) {
	f.Add([]byte{5, 1, 5, 3}, uint8(3), true)
	f.Fuzz(func(t *testing.T, data []byte, n uint8, ascending bool) {
		if len(data) > 1024 {
			return
		}
		a, b := []*Message{}, []*Message{}
		ids := map[string]bool{}
		for i, v := range data {
			id := strconv.Itoa(int(v))
			ids[id] = true
			m := &Message{ID: id}
			if i%2 == 0 {
				a = append(a, m)
			} else {
				b = append(b, m)
			}
		}
		limit := int(n) + 1
		out := mergeMessages(a, b, limit, ascending)
		expected := []string{}
		for id := range ids {
			expected = append(expected, id)
		}
		sort.Strings(expected)
		if !ascending {
			sort.Sort(sort.Reverse(sort.StringSlice(expected)))
		}
		if len(expected) > limit {
			expected = expected[:limit]
		}
		if len(out) != len(expected) {
			t.Fatal("lost page entries")
		}
		for i, m := range out {
			if m.ID != expected[i] {
				t.Fatal("order/dedup invariant")
			}
		}
	})
}
