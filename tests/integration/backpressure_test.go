//go:build integration

package integration

import (
	"context"
	"github.com/megachat/megachat/internal/common/backpressure"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"testing"
	"time"
)

func TestBackpressureAndStreamCapacity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nc, err := nats.Connect(env("TEST_NATS_URL", "nats://127.0.0.1:14222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	var chat jetstream.Consumer
	for _, pair := range []struct{ stream, subject, consumer string }{{"CHAT", "chat.room.>", "chat-service"}, {"PUSH", "push.deliver.>", "push-service"}} {
		_ = js.DeleteStream(context.Background(), pair.stream)
		policy := jetstream.LimitsPolicy
		if pair.stream == "PUSH" {
			policy = jetstream.WorkQueuePolicy
		}
		if _, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: pair.stream, Subjects: []string{pair.subject}, Storage: jetstream.FileStorage, Retention: policy}); err != nil {
			t.Fatal(err)
		}
		defer js.DeleteStream(context.Background(), pair.stream)
		consumer, e := js.CreateConsumer(ctx, pair.stream, jetstream.ConsumerConfig{Durable: pair.consumer, AckPolicy: jetstream.AckExplicitPolicy})
		if e != nil {
			t.Fatal(e)
		}
		if pair.stream == "CHAT" {
			chat = consumer
		}
	}
	gate := backpressure.New(1, 1)
	gate.Sample(0, false)
	done := make(chan struct{})
	go func() { defer close(done); gate.Monitor(ctx, js) }()
	defer func() { cancel(); <-done }()
	wait := func(allowed bool) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			release, e := gate.Admit()
			if e == nil {
				release()
			}
			if (e == nil) == allowed {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("admission state did not converge", allowed)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	wait(true)
	if _, err = js.Publish(ctx, "chat.room.pressure", []byte("pending")); err != nil {
		t.Fatal(err)
	}
	wait(false)
	msg, err := chat.Next(jetstream.FetchMaxWait(3 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err = msg.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	wait(true)
	_ = js.DeleteStream(context.Background(), "CAPACITY")
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "CAPACITY", Subjects: []string{"capacity"}, Storage: jetstream.FileStorage, MaxBytes: 4096, Discard: jetstream.DiscardNew})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "CAPACITY")
	accepted := 0
	for i := 0; i < 10; i++ {
		if _, err = js.Publish(ctx, "capacity", make([]byte, 1024)); err != nil {
			break
		}
		accepted++
	}
	if err == nil || accepted == 0 {
		t.Fatal("stream failed to enforce capacity")
	}
	info, err := stream.Info(ctx)
	if err != nil || int(info.State.Msgs) != accepted {
		t.Fatal("accepted data evicted", info, err)
	}
	if _, err = stream.GetMsg(ctx, 1); err != nil {
		t.Fatal("first accepted message lost", err)
	}
}
