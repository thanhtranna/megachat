package repository

import (
	"context"
	"errors"
	"testing"
)

type historyRepo struct {
	MessageRepository
	limit    int
	before   string
	messages []*Message
	err      error
}

func (r *historyRepo) GetHistory(_ context.Context, _ string, before string, limit int) ([]*Message, error) {
	r.limit = limit
	r.before = before
	return r.messages, r.err
}

func TestHistoryCacheAlwaysUsesAuthoritativeStorage(t *testing.T) {
	for _, before := range []string{"", "cursor"} {
		backing := &historyRepo{messages: make([]*Message, 101)}
		// nil Redis deliberately proves reads don't rely on a partial/expired cache.
		cached := NewCacheDecorator(backing, nil, 0)
		msgs, err := cached.GetHistory(context.Background(), "r1", before, 101)
		if err != nil || len(msgs) != 101 || backing.limit != 101 || backing.before != before {
			t.Fatalf("lookahead lost: len=%d limit=%d err=%v", len(msgs), backing.limit, err)
		}
	}
}

func TestHistoryStorageErrorIsNotHiddenByCache(t *testing.T) {
	want := errors.New("storage unavailable")
	backing := &historyRepo{err: want}
	_, err := NewCacheDecorator(backing, nil, 0).GetHistory(context.Background(), "r1", "", 51)
	if !errors.Is(err, want) {
		t.Fatalf("error %v", err)
	}
}

func TestHistoryFetchLimitAllowsLookahead(t *testing.T) {
	if got := historyFetchLimit(101); got != 101 {
		t.Fatalf("maximum page lookahead truncated to %d", got)
	}
}
