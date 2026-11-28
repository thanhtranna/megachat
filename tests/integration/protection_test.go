//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/gateway/middleware"
	"github.com/redis/go-redis/v9"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSharedAuthLimit(t *testing.T) {
	ctx := context.Background()
	a := redis.NewClient(&redis.Options{Addr: env("TEST_REDIS_ADDR", "127.0.0.1:16379")})
	defer a.Close()
	b := redis.NewClient(&redis.Options{Addr: env("TEST_REDIS_ADDR", "127.0.0.1:16379")})
	defer b.Close()
	limits := []middleware.RedisAuthLimiter{{Client: a, AccountLimit: 3, IPLimit: 3, Window: time.Second}, {Client: b, AccountLimit: 3, IPLimit: 3, Window: time.Second}}
	id := fmt.Sprintf("auth-test-%d", time.Now().UnixNano())
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			wait, err := limits[i%2].Allow(ctx, "account", id)
			if err != nil {
				t.Error(err)
			} else if wait == 0 {
				allowed.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if allowed.Load() != 3 {
		t.Fatalf("allowed %d", allowed.Load())
	}
	time.Sleep(1100 * time.Millisecond)
	if wait, err := limits[1].Allow(ctx, "account", id); err != nil || wait != 0 {
		t.Fatal(wait, err)
	}
}
func TestConcurrentGroupCapacity(t *testing.T) {
	db := storageDB(t)
	repo := repository.NewScyllaRoomRepo(db)
	ctx := context.Background()
	room := &repository.Room{ID: "bounded", Name: "Bounded", Type: "group", CreatedBy: "owner", MemberIDs: []string{"owner"}}
	for i := 0; i < 254; i++ {
		room.MemberIDs = append(room.MemberIDs, fmt.Sprintf("u%d", i))
	}
	if err := repo.CreateRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	var success atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := repo.AddMember(ctx, room.ID, fmt.Sprintf("new%d", i))
			if err == nil {
				success.Add(1)
			} else if !errors.Is(err, repository.ErrValidation) {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	got, err := repo.GetRoom(ctx, room.ID)
	if err != nil {
		t.Fatal(err)
	}
	if success.Load() != 1 || len(got.MemberIDs) != 256 {
		t.Fatalf("success=%d members=%d", success.Load(), len(got.MemberIDs))
	}
	if err := repo.RemoveMember(ctx, room.ID, "owner"); !errors.Is(err, repository.ErrValidation) {
		t.Fatal("owner removed", err)
	}
	if err := repo.AddMember(ctx, room.ID, "u0"); err != nil {
		t.Fatal("idempotent add", err)
	}
}
