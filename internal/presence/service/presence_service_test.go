package service

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestUpdatePresence_InsertThenStatus(t *testing.T) {
	ps := NewPresenceService(zerolog.Nop(), 90*time.Second)

	if !ps.UpdatePresence("u1", "d1", "online") {
		t.Fatal("first update should be accepted")
	}
	if got := ps.GetStatus("u1"); got != "online" {
		t.Fatalf("GetStatus: want online, got %q", got)
	}
	if got := ps.onlineCount.Load(); got != 1 {
		t.Fatalf("onlineCount: want 1, got %d", got)
	}
}

func TestUpdatePresence_OnlineOfflineToggle(t *testing.T) {
	ps := NewPresenceService(zerolog.Nop(), 90*time.Second)

	ps.UpdatePresence("u1", "d1", "online")
	if got := ps.onlineCount.Load(); got != 1 {
		t.Fatalf("after online: want 1, got %d", got)
	}

	// A subsequent offline update (newer ts) flips the counter.
	time.Sleep(2 * time.Millisecond) // ensure TimestampMs strictly newer
	ps.UpdatePresence("u1", "d1", "offline")
	if got := ps.onlineCount.Load(); got != 0 {
		t.Fatalf("after offline: want 0, got %d", got)
	}
	if got := ps.GetStatus("u1"); got != "offline" {
		t.Fatalf("GetStatus: want offline, got %q", got)
	}

	// Re-online again — counter must go back up, not stay.
	time.Sleep(2 * time.Millisecond)
	ps.UpdatePresence("u1", "d1", "online")
	if got := ps.onlineCount.Load(); got != 1 {
		t.Fatalf("after re-online: want 1, got %d", got)
	}
}

func TestApplyEntry_LWWRejectsStale(t *testing.T) {
	ps := NewPresenceService(zerolog.Nop(), 90*time.Second)

	now := time.Now().UnixMilli()
	newer := &presenceEntry{UserID: "u1", Status: "online", TimestampMs: now}
	older := &presenceEntry{UserID: "u1", Status: "offline", TimestampMs: now - 500}

	if !ps.applyEntry(newer) {
		t.Fatal("newer entry should be accepted")
	}
	if ps.applyEntry(older) {
		t.Fatal("older entry must be rejected by LWW")
	}
	if got := ps.GetStatus("u1"); got != "online" {
		t.Fatalf("status after rejected stale: want online, got %q", got)
	}
}

func TestGetStatus_StaleEntryReportsOffline(t *testing.T) {
	// Heartbeat timeout of 10ms — trivial to expire within a test.
	ps := NewPresenceService(zerolog.Nop(), 10*time.Millisecond)

	ps.UpdatePresence("u1", "d1", "online")
	if got := ps.GetStatus("u1"); got != "online" {
		t.Fatalf("fresh: want online, got %q", got)
	}
	time.Sleep(30 * time.Millisecond)
	if got := ps.GetStatus("u1"); got != "offline" {
		t.Fatalf("stale: want offline (synthetic), got %q", got)
	}
}

func TestMergeRemote_IgnoresOwnEchoes(t *testing.T) {
	ps := NewPresenceService(zerolog.Nop(), 90*time.Second)
	ps.serverID = "pod-a"

	entry := &presenceEntry{
		UserID:      "u1",
		Status:      "online",
		TimestampMs: time.Now().UnixMilli(),
		ServerID:    "pod-a", // same pod — must be dropped
	}
	ps.mergeRemote(entry)
	if got := ps.GetStatus("u1"); got != "offline" {
		t.Fatalf("self-echo should be ignored, got %q", got)
	}

	// Different origin — accepted.
	entry.ServerID = "pod-b"
	ps.mergeRemote(entry)
	if got := ps.GetStatus("u1"); got != "online" {
		t.Fatalf("remote gossip: want online, got %q", got)
	}
}

func TestGetBulkStatus(t *testing.T) {
	ps := NewPresenceService(zerolog.Nop(), 90*time.Second)

	ps.UpdatePresence("u1", "d1", "online")
	ps.UpdatePresence("u2", "d1", "away")
	// u3 never updated

	results := ps.GetBulkStatus([]string{"u1", "u2", "u3"})
	want := map[string]string{"u1": "online", "u2": "away", "u3": "offline"}
	if len(results) != 3 {
		t.Fatalf("want 3 results, got %d", len(results))
	}
	for _, r := range results {
		if r["status"] != want[r["user_id"]] {
			t.Fatalf("user %s: want %q, got %q", r["user_id"], want[r["user_id"]], r["status"])
		}
	}
}

func TestUpdatePresence_ConcurrentSameUser(t *testing.T) {
	// Run under `-race` — stresses the per-shard mutex and onlineCount deltas.
	ps := NewPresenceService(zerolog.Nop(), 90*time.Second)

	const N = 200
	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			status := "online"
			if i%2 == 0 {
				status = "offline"
			}
			ps.UpdatePresence("u1", fmt.Sprintf("d%d", i), status)
		}(i)
	}
	wg.Wait()

	// The final counter must be 0 or 1 — never negative, never >1 for a
	// single user. This is the invariant the online/offline delta must hold.
	got := ps.onlineCount.Load()
	if got < 0 || got > 1 {
		t.Fatalf("onlineCount drifted: got %d (want 0 or 1)", got)
	}
}
