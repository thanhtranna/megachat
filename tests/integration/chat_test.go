//go:build integration

package integration

import (
	"github.com/megachat/megachat/internal/common/tracing"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/gorilla/websocket"
	ch "github.com/megachat/megachat/internal/chat/handler"
	"github.com/megachat/megachat/internal/chat/repository"
	cs "github.com/megachat/megachat/internal/chat/service"
	"github.com/megachat/megachat/internal/common/auth"
	"github.com/megachat/megachat/internal/common/recovery"
	gh "github.com/megachat/megachat/internal/gateway/handler"
	gn "github.com/megachat/megachat/internal/gateway/nats"
	"github.com/megachat/megachat/internal/gateway/ws"
	ps "github.com/megachat/megachat/internal/push/service"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"golang.org/x/crypto/bcrypt"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func TestChatLifecycle(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(old)
	defer func() { _ = provider.Shutdown(context.Background()) }()

	ctx := context.Background()
	log := zerolog.Nop()
	keyspace := fmt.Sprintf("test_%d", time.Now().UnixNano())
	addr := env("TEST_SCYLLA_ADDR", "127.0.0.1:19042")
	if err := repository.Migrate([]string{addr}, keyspace); err != nil {
		t.Fatal(err)
	}
	host, port := strings.Split(addr, ":")[0], 19042
	fmt.Sscanf(strings.Split(addr, ":")[1], "%d", &port)
	cluster := gocql.NewCluster(host)
	cluster.Port = port
	cluster.Keyspace = keyspace
	cluster.Timeout = 10 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	defer db.Query("DROP KEYSPACE " + keyspace).Exec()
	if err = repository.ApplyMigrations(db); err != nil {
		t.Fatalf("rerun migrations: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: env("TEST_REDIS_ADDR", "127.0.0.1:16379")})
	defer rdb.Close()
	if err = rdb.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	svc := auth.NewService("integration-secret", time.Hour, 24*time.Hour).WithSessions(auth.RedisSessions{Client: rdb})
	nc, err := nats.Connect(env("TEST_NATS_URL", "nats://127.0.0.1:14222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	for _, config := range []jetstream.StreamConfig{
		{Name: "CHAT", Subjects: []string{"chat.room.>"}, Storage: jetstream.FileStorage},
		{Name: "PUSH", Subjects: []string{"push.deliver.>"}, Storage: jetstream.FileStorage, Retention: jetstream.WorkQueuePolicy},
	} {
		if _, err = js.CreateOrUpdateStream(ctx, config); err != nil {
			t.Fatal(err)
		}
		defer js.DeleteStream(ctx, config.Name)
	}
	if err = recovery.Setup(ctx, js, 1); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(ctx, "DEAD_LETTERS")
	msgRepo := repository.NewScyllaMessageRepo(db)
	roomRepo := repository.NewScyllaRoomRepo(db)
	chat := cs.NewChatService(repository.NewCacheDecorator(msgRepo, rdb, time.Minute), roomRepo, js, log)
	cmux := http.NewServeMux()
	ch.NewChatHandler(chat, log, svc).WithSync(repository.ScyllaSyncRepo{DB: db}).RegisterRoutes(cmux)
	chatHTTP := httptest.NewServer(tracing.HTTP(cmux))
	defer chatHTTP.Close()
	hub := ws.NewHub(log)
	wsh := gh.NewWSHandler(hub, svc, gn.NewPublisher(js), gh.NewChatMembershipClient(chatHTTP.URL, "", log), nil, log, gh.WSHandlerOptions{Identities: gh.ScyllaIdentityStore{DB: db}})
	defer wsh.Shutdown(ctx)
	gmux := http.NewServeMux()
	ah := gh.NewAuthHandler(db, svc, bcrypt.MinCost, log)
	gmux.HandleFunc("POST /api/v1/auth/register", ah.Register)
	gmux.HandleFunc("POST /api/v1/auth/login", ah.Login)
	gh.RegisterSessionRoutes(gmux, svc)
	gmux.HandleFunc("/ws", wsh.ServeWS)
	gateway := httptest.NewServer(tracing.HTTP(gmux))
	defer gateway.Close()
	call := func(method, url, token string, body any, want int) []byte {
		t.Helper()
		data, _ := json.Marshal(body)
		req, _ := http.NewRequest(method, url, bytes.NewReader(data))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != want {
			t.Fatalf("%s %s: %d want %d: %s", method, url, resp.StatusCode, want, raw)
		}
		return raw
	}
	type account struct {
		UserID  string `json:"user_id"`
		Access  string `json:"access_token"`
		Refresh string `json:"refresh_token"`
	}
	register := func(name string) account {
		var a account
		json.Unmarshal(call("POST", gateway.URL+"/api/v1/auth/register", "", map[string]string{"username": name, "password": "password123"}, 201), &a)
		t.Cleanup(func() { rdb.Del(ctx, "auth:sessions:{"+a.UserID+"}") })
		return a
	}
	alice, bob := register("alice"), register("bob")
	var room repository.Room
	json.Unmarshal(call("POST", chatHTTP.URL+"/rooms", alice.Access, map[string]any{"name": "integration", "member_ids": []string{bob.UserID}}, 201), &room)
	dial := func(token string) *websocket.Conn {
		t.Helper()
		c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(gateway.URL, "http")+"/ws?token="+token, nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	sender, receiver := dial(alice.Access), dial(bob.Access)
	defer sender.Close()
	defer receiver.Close()
	sub, err := gn.NewSubscriber(nc, hub, log).SubscribeRoomBroadcast()
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	nc.Flush()
	consumer, err := js.CreateOrUpdateConsumer(ctx, "CHAT", jetstream.ConsumerConfig{Durable: "chat-service", AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: -1})
	if err != nil {
		t.Fatal(err)
	}
	startConsumer := func() jetstream.ConsumeContext {
		c, e := consumer.Consume(func(m jetstream.Msg) {
			if err := chat.ProcessIncomingMessage(tracing.Extract(ctx, m.Headers()), m.Data()); err != nil {
				_ = recovery.Failed(js, m, 2, err)
				return
			}
			m.Ack()
		})
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	consumption := startConsumer()
	defer func() { consumption.Stop() }()
	push := ps.NewPushService(1, log, ps.WithNATS(nc))
	pc, err := js.CreateOrUpdateConsumer(ctx, "PUSH", jetstream.ConsumerConfig{Durable: "push-service", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	pushing, err := pc.Consume(func(m jetstream.Msg) {
		var e ps.PushEnvelope
		if json.Unmarshal(m.Data(), &e) == nil && push.DeliverConfirmedContext(tracing.Extract(ctx, m.Headers()), &e) == nil {
			m.Ack()
		} else {
			m.Nak()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pushing.Stop()
	send := func(clientID, content string) string {
		t.Helper()
		if err := sender.WriteJSON(map[string]any{"type": "send_message", "payload": map[string]string{"msg_id": clientID, "room_id": room.ID, "content": content, "type": "text"}}); err != nil {
			t.Fatal(err)
		}
		sender.SetReadDeadline(time.Now().Add(10 * time.Second))
		var reply struct {
			Type    string `json:"type"`
			Payload struct {
				ID    string `json:"message_id"`
				State string `json:"state"`
			} `json:"payload"`
		}
		if err := sender.ReadJSON(&reply); err != nil {
			t.Fatal(err)
		}
		if reply.Type != "ack" || reply.Payload.State != "accepted" {
			t.Fatalf("unexpected ack: %+v", reply)
		}
		return reply.Payload.ID
	}
	id := send("retry-key", "hello")
	receiver.SetReadDeadline(time.Now().Add(10 * time.Second))
	var event map[string]any
	if err := receiver.ReadJSON(&event); err != nil {
		t.Fatal(err)
	}
	if event["type"] != "message" {
		t.Fatal(event)
	}
	traceDeadline := time.Now().Add(time.Second)
	for {
		var sendTrace trace.TraceID
		for _, span := range recorder.Ended() {
			if span.Name() == "websocket send" {
				sendTrace = span.SpanContext().TraceID()
				break
			}
		}
		found := map[string]bool{}
		for _, span := range recorder.Ended() {
			if sendTrace.IsValid() && span.SpanContext().TraceID() == sendTrace {
				found[span.Name()] = true
			}
		}
		if found["chat publish"] && found["chat process"] && found["message persist"] && found["push dispatch"] && found["gateway delivery"] {
			break
		}
		if time.Now().After(traceDeadline) {
			t.Fatalf("trace discontinuity: %v", found)
		}
		time.Sleep(time.Millisecond)
	}
	if retry := send("retry-key", "hello"); retry != id {
		t.Fatal("retry changed message ID")
	}
	// Capture the commit-sequence cursor at `id` (the current head) so the
	// catch-up below resumes from exactly after it via the reliable ?cursor=
	// path. after_id is no longer accepted as a sync cursor.
	var cp struct {
		Cursor string `json:"cursor"`
	}
	json.Unmarshal(call("GET", chatHTTP.URL+"/rooms/"+room.ID+"/checkpoint", bob.Access, nil, 200), &cp)
	// Consumer restart + offline receiver: queued messages must persist and catch up.
	receiver.Close()
	consumption.Stop()
	id2 := send("offline-key", "offline")
	consumption = startConsumer()
	deadline := time.Now().Add(10 * time.Second)
	for {
		m, _ := msgRepo.GetMessage(ctx, room.ID, id2)
		if m != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("message not persisted after restart")
		}
		time.Sleep(50 * time.Millisecond)
	}
	syncURL := chatHTTP.URL + "/rooms/" + room.ID + "/sync?cursor=" + cp.Cursor
	var syncReply struct {
		Messages []repository.Message `json:"messages"`
	}
	json.Unmarshal(call("GET", syncURL, bob.Access, nil, 200), &syncReply)
	if len(syncReply.Messages) != 1 || syncReply.Messages[0].ID != id2 {
		t.Fatalf("catch-up: %+v", syncReply)
	}
	// after_id is rejected now; clients must use the commit-sequence cursor.
	call("GET", chatHTTP.URL+"/rooms/"+room.ID+"/sync?after_id="+id, bob.Access, nil, 400)
	// Concurrent receipt updates cannot move the cursor backward.
	repo := repository.ScyllaSyncRepo{DB: db}
	var wg sync.WaitGroup
	for _, mid := range []string{id2, id, id2, id} {
		wg.Add(1)
		go func(mid string) {
			defer wg.Done()
			if err := repo.Advance(ctx, room.ID, bob.UserID, "read", mid); err != nil {
				t.Error(err)
			}
		}(mid)
	}
	wg.Wait()
	receipts, err := repo.Receipts(ctx, room.ID)
	if err != nil || len(receipts) != 1 || receipts[0].ReadID != id2 {
		t.Fatalf("receipts: %+v %v", receipts, err)
	}
	call("POST", chatHTTP.URL+"/rooms/"+room.ID+"/receipts", bob.Access, map[string]string{"kind": "delivered", "message_id": id}, 204)
	call("GET", chatHTTP.URL+"/rooms/"+room.ID+"/messages/"+id2+"/status", alice.Access, nil, 200)
	outsider := register("outsider")
	call("GET", syncURL, outsider.Access, nil, 403)
	// Login/rotation/reuse/revocation are checked against real Redis.
	var login account
	json.Unmarshal(call("POST", gateway.URL+"/api/v1/auth/login", "", map[string]string{"username": "alice", "password": "password123"}, 200), &login)
	var rotated auth.TokenPair
	json.Unmarshal(call("POST", gateway.URL+"/api/v1/auth/refresh", "", map[string]string{"refresh_token": login.Refresh}, 200), &rotated)
	call("GET", gateway.URL+"/api/v1/auth/sessions", rotated.AccessToken, nil, 200)
	call("POST", gateway.URL+"/api/v1/auth/refresh", "", map[string]string{"refresh_token": login.Refresh}, 401)
	call("GET", gateway.URL+"/api/v1/auth/sessions", rotated.AccessToken, nil, 401)
	call("POST", gateway.URL+"/api/v1/auth/logout", bob.Access, nil, 204)
	call("GET", chatHTTP.URL+"/rooms", bob.Access, nil, 401)
	// Poison message survives in the archive and is available for explicit replay.
	if _, err := js.Publish(ctx, "chat.room.poison", []byte("not-json")); err != nil {
		t.Fatal(err)
	}
	dlq, err := js.Stream(ctx, "DEAD_LETTERS")
	if err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		info, e := dlq.Info(ctx)
		if e == nil && info.State.Msgs > 0 {
			raw, e := dlq.GetMsg(ctx, info.State.LastSeq)
			if e != nil {
				t.Fatal(e)
			}
			var entry recovery.Entry
			if json.Unmarshal(raw.Data, &entry) != nil || string(entry.Data) != "not-json" {
				t.Fatal("invalid archive")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("poison message not archived")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if os.Getenv("MEGACHAT_CHAOS") == "1" {
		t.Run("gateway_process_crash_lost_ack", func(t *testing.T) { gatewayCrashRetry(t, db, chatHTTP.URL, alice.Access, alice.UserID, room.ID) })
	}

}
