//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/gocql/gocql"
	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/oklog/ulid/v2"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

func storageDB(t *testing.T) *gocql.Session {
	t.Helper()
	addr := env("TEST_SCYLLA_ADDR", "127.0.0.1:19042")
	ks := fmt.Sprintf("storage_%d", time.Now().UnixNano())
	if err := repository.Migrate([]string{addr}, ks); err != nil {
		t.Fatal(err)
	}
	host, portString, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(portString)
	c := gocql.NewCluster(host)
	c.Port = port
	c.Keyspace = ks
	c.Timeout = 3 * time.Second
	db, err := c.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Query("DROP KEYSPACE " + ks).Exec(); db.Close() })
	return db
}
func testMessage(room, content string, when time.Time) *repository.Message {
	return &repository.Message{RoomID: room, ID: ulid.MustNew(ulid.Timestamp(when), rand.Reader).String(), SenderID: "sender", Type: "text", Content: content, TimestampMs: when.UnixMilli()}
}
func TestBucketPaginationAndCommitOrder(t *testing.T) {
	db := storageDB(t)
	ctx := context.Background()
	repo := repository.NewScyllaMessageRepo(db)
	now := time.Now()
	newer := testMessage("room", "newer", now)
	older := testMessage("room", "late older month", now.AddDate(0, -2, 0))
	for _, m := range []*repository.Message{newer, older} {
		if err := repo.SaveMessage(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	rows, head, err := repo.AfterSequence(ctx, "room", newer.Sequence, 10)
	if err != nil || head != 2 || len(rows) != 1 || rows[0].ID != older.ID {
		t.Fatalf("late commit skipped: %+v %d %v", rows, head, err)
	}
	history, err := repo.GetHistory(ctx, "room", "", 1)
	if err != nil || len(history) != 1 || history[0].ID != newer.ID {
		t.Fatal(history, err)
	}
	history, err = repo.GetHistory(ctx, "room", newer.ID, 1)
	if err != nil || len(history) != 1 || history[0].ID != older.ID {
		t.Fatal(history, err)
	}
	receipts := repository.ScyllaSyncRepo{DB: db}
	for _, id := range []string{older.ID, newer.ID, older.ID} {
		if err = receipts.Advance(ctx, "room", "user", "read", id); err != nil {
			t.Fatal(err)
		}
	}
	values, err := receipts.Receipts(ctx, "room")
	if err != nil || values[0].ReadSequence != 2 || values[0].ReadID != older.ID {
		t.Fatal(values, err)
	}
	// Retries across independent repository instances keep one committed sequence.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			copy := *older
			if err := repository.NewScyllaMessageRepo(db).SaveMessage(ctx, &copy); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if head, err = repo.Head(ctx, "room"); err != nil || head != 2 {
		t.Fatal(head, err)
	}
	if err = db.Query(`DELETE FROM room_commit_log WHERE room_id=? AND segment=? AND sequence=?`, "room", int64(0), int64(1)).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = repo.AfterSequence(ctx, "room", 0, 10); !errors.Is(err, repository.ErrCursorExpired) {
		t.Fatalf("missing log entry silently skipped: %v", err)
	}
}
func TestRecoverInterruptedCommit(t *testing.T) {
	db := storageDB(t)
	ctx := context.Background()
	for _, phase := range []string{"reserved", "message_written", "log_written"} {
		t.Run(phase, func(t *testing.T) {
			pending := testMessage(phase, "pending", time.Now())
			pending.Sequence = 1
			pending.PersistedAtMs = time.Now().UnixMilli()
			raw, _ := json.Marshal(pending)
			bucket, _ := repository.MessageBucket(pending.ID)
			if err := db.Query(`INSERT INTO room_commits (room_id,committed,pending) VALUES (?,0,?)`, phase, string(raw)).Exec(); err != nil {
				t.Fatal(err)
			}
			if phase != "reserved" {
				if err := db.Query(`INSERT INTO messages_v2 (room_id,bucket,msg_id,body) VALUES (?,?,?,?)`, phase, bucket, pending.ID, string(raw)).Exec(); err != nil {
					t.Fatal(err)
				}
			}
			if phase == "log_written" {
				if err := db.Query(`INSERT INTO room_commit_log (room_id,segment,sequence,body) VALUES (?,0,1,?)`, phase, string(raw)).Exec(); err != nil {
					t.Fatal(err)
				}
			}
			repo := repository.NewScyllaMessageRepo(db)
			rows, head, err := repo.AfterSequence(ctx, phase, 0, 10)
			if err != nil || head != 0 || len(rows) != 0 {
				t.Fatal("exposed an uncommitted cursor", err)
			}
			next := testMessage(phase, "next", time.Now())
			if err = repo.SaveMessage(ctx, next); err != nil {
				t.Fatal(err)
			}
			rows, head, err = repo.AfterSequence(ctx, phase, 0, 10)
			if err != nil || head != 2 || len(rows) != 2 || rows[0].ID != pending.ID || next.Sequence != 2 {
				t.Fatal("recovery lost pending commit", rows, head, err)
			}
		})
	}
}

func TestCommitSegmentBoundary(t *testing.T) {
	db := storageDB(t)
	ctx := context.Background()
	repo := repository.NewScyllaMessageRepo(db)
	// Earlier segments represent an already consumed checkpoint.
	if err := db.Query(`INSERT INTO room_commits (room_id,committed,pending) VALUES ('boundary',9999,'')`).Exec(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := repo.SaveMessage(ctx, testMessage("boundary", fmt.Sprint(i), time.Now())); err != nil {
			t.Fatal(err)
		}
	}
	rows, head, err := repo.AfterSequence(ctx, "boundary", 9999, 10)
	if err != nil || head != 10001 || len(rows) != 2 || rows[0].Sequence != 10000 || rows[1].Sequence != 10001 {
		t.Fatal(rows, head, err)
	}
}
