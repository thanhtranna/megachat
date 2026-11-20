//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/gorilla/websocket"
	"github.com/megachat/megachat/internal/chat/repository"
	"github.com/megachat/megachat/internal/common/auth"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
)

func requireChaos(t *testing.T) {
	t.Helper()
	if os.Getenv("MEGACHAT_CHAOS") != "1" {
		t.Skip("set MEGACHAT_CHAOS=1 for isolated Docker/process fault tests")
	}
	for _, key := range []string{"TEST_SCYLLA_ADDR", "TEST_REDIS_ADDR", "TEST_NATS_URL"} {
		if os.Getenv(key) != "" {
			t.Fatal("chaos tests refuse endpoint overrides")
		}
	}
}
func pauseDependency(t *testing.T, service string) func() {
	t.Helper()
	path, err := filepath.Abs("compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	run := func(action string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		return exec.CommandContext(ctx, "docker", "compose", "-p", "megachat-integration", "-f", path, action, service).Run()
	}
	if err = run("pause"); err != nil {
		t.Fatal(err)
	}
	resumed := false
	resume := func() {
		if !resumed {
			if err := run("unpause"); err != nil {
				t.Error(err)
			} else {
				resumed = true
			}
		}
	}
	t.Cleanup(resume)
	return resume
}
func TestDependencyFaults(t *testing.T) {
	requireChaos(t)
	db := storageDB(t)
	ctx := context.Background()
	redisClient := redis.NewClient(&redis.Options{Addr: "127.0.0.1:16379", ReadTimeout: 200 * time.Millisecond, WriteTimeout: 200 * time.Millisecond, MaxRetries: -1})
	defer redisClient.Close()
	svc := auth.NewService("fault-test", time.Hour, time.Hour).WithSessions(auth.RedisSessions{Client: redisClient})
	uid := fmt.Sprintf("fault-%d", time.Now().UnixNano())
	pair, err := svc.NewSession(ctx, uid, "fault", "device")
	if err != nil {
		t.Fatal(err)
	}
	defer redisClient.Del(ctx, "auth:sessions:{"+uid+"}")
	resumeRedis := pauseDependency(t, "redis")
	if _, err = svc.ValidateToken(pair.AccessToken); err == nil {
		t.Fatal("Redis outage failed open")
	}
	resumeRedis()
	if _, err = svc.ValidateToken(pair.AccessToken); err != nil {
		t.Fatal("session failed to recover", err)
	}
	nc, err := nats.Connect("nats://127.0.0.1:14222")
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: "FAULTS", Subjects: []string{"faults.storage"}, Storage: jetstream.FileStorage})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(ctx, "FAULTS")
	candidate := testMessage("fault-room", "accepted before storage outage", time.Now())
	data, _ := json.Marshal(candidate)
	if _, err = js.Publish(ctx, "faults.storage", data); err != nil {
		t.Fatal(err)
	}
	consumer, err := js.CreateConsumer(ctx, "FAULTS", jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	fetch := func() jetstream.Msg {
		t.Helper()
		batch, e := consumer.Fetch(1, jetstream.FetchMaxWait(5*time.Second))
		if e != nil {
			t.Fatal(e)
		}
		for m := range batch.Messages() {
			return m
		}
		t.Fatal("accepted message lost", batch.Error())
		return nil
	}
	msg := fetch()
	resumeScylla := pauseDependency(t, "scylla")
	timeout, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	err = repository.NewScyllaMessageRepo(db).SaveMessage(timeout, candidate)
	cancel()
	if err == nil {
		t.Fatal("expected Scylla timeout")
	}
	_ = msg.Nak()
	resumeScylla()
	msg = fetch()
	deadline := time.Now().Add(20 * time.Second)
	for {
		err = repository.NewScyllaMessageRepo(db).SaveMessage(ctx, candidate)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err = msg.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	copy := *candidate
	if err = repository.NewScyllaMessageRepo(db).SaveMessage(ctx, &copy); err != nil {
		t.Fatal(err)
	}
	if copy.ID != candidate.ID || copy.Sequence != 1 {
		t.Fatal("retry changed identity", copy)
	}
}
func gatewayCrashRetry(t *testing.T, db *gocql.Session, chatURL, token, uid, room string) {
	requireChaos(t)
	binary := filepath.Join(t.TempDir(), "gateway")
	build := exec.Command("go", "build", "-o", binary, "./cmd/gateway")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build gateway: %v %s", err, out)
	}
	freePort := func() int {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		p := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		return p
	}
	port, metricsPort := freePort(), freePort()
	start := func() *exec.Cmd {
		cmd := exec.Command(binary)
		cmd.Env = append(os.Environ(), "ENVIRONMENT=dev", "HTTP_PORT="+fmt.Sprint(port), "METRICS_PORT="+fmt.Sprint(metricsPort), "JWT_SECRET=integration-secret", "INTERNAL_AUTH_TOKEN=", "NATS_URLS=nats://127.0.0.1:14222", "REDIS_ADDRS=127.0.0.1:16379", "SCYLLA_HOSTS=127.0.0.1:19042", "SCYLLA_KEYSPACE="+db.Query("").Keyspace(), "CHAT_SERVICE_URL="+chatURL, "MINIO_ENDPOINT=127.0.0.1:1")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		deadline := time.Now().Add(30 * time.Second)
		for {
			resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/health", port))
			if err == nil {
				_ = resp.Body.Close()
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("gateway startup timed out")
			}
			time.Sleep(100 * time.Millisecond)
		}
		time.Sleep(1500 * time.Millisecond) // first backlog sample must complete
		return cmd
	}
	connect := func() *websocket.Conn {
		c, _, err := websocket.DefaultDialer.Dial(fmt.Sprintf("ws://127.0.0.1:%d/ws?token=%s", port, token), nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	payload := map[string]any{"type": "send_message", "payload": map[string]string{"msg_id": "crash-lost-ack", "room_id": room, "content": "survive process death", "type": "text"}}
	process := start()
	socket := connect()
	if err := socket.WriteJSON(payload); err != nil {
		t.Fatal(err)
	}
	var accepted bool
	var originalID string
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := db.Query(`SELECT accepted,msg_id FROM message_identity WHERE sender_id=? AND room_id=? AND client_id=?`, uid, room, "crash-lost-ack").Scan(&accepted, &originalID)
		if err == nil && accepted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("send was never accepted")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Never read the ACK. Terminate the process and retry against a fresh gateway.
	_ = process.Process.Kill()
	_ = process.Wait()
	_ = socket.Close()
	process = start()
	socket = connect()
	defer socket.Close()
	if err := socket.WriteJSON(payload); err != nil {
		t.Fatal(err)
	}
	_ = socket.SetReadDeadline(time.Now().Add(10 * time.Second))
	var reply struct {
		Type    string `json:"type"`
		Payload struct {
			ID string `json:"message_id"`
		} `json:"payload"`
	}
	if err := socket.ReadJSON(&reply); err != nil {
		t.Fatal(err)
	}
	if reply.Type != "ack" || reply.Payload.ID != originalID {
		t.Fatalf("crash retry identity changed: %+v", reply)
	}
	_ = process.Process.Kill()
	_ = process.Wait()
}
