// Replay retains the archive for audit. Inspect a record before explicitly replaying.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"

	"github.com/megachat/megachat/internal/common/config"
	"github.com/megachat/megachat/internal/common/infra"
	"github.com/megachat/megachat/internal/common/recovery"
)

func main() {
	seq := flag.Uint64("sequence", 0, "DEAD_LETTERS stream sequence (required)")
	replay := flag.Bool("replay", false, "republish the inspected message; default is inspect only")
	flag.Parse()
	if *seq == 0 {
		log.Fatal("-sequence is required")
	}
	c := config.Load()
	nc, js, err := infra.InitNATS(c.NATS, zerolog.Nop())
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = nc.Drain() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := js.Stream(ctx, "DEAD_LETTERS")
	if err != nil {
		log.Fatal(err)
	}
	raw, err := stream.GetMsg(ctx, *seq)
	if err != nil {
		log.Fatal(err)
	}
	var entry recovery.Entry
	if err = json.Unmarshal(raw.Data, &entry); err != nil {
		log.Fatal(err)
	}
	if !*replay {
		fmt.Println(string(raw.Data))
		return
	}
	if (!strings.HasPrefix(entry.Subject, "chat.room.") && !strings.HasPrefix(entry.Subject, "push.deliver.")) || strings.ContainsAny(entry.Subject, " *>\t\n") {
		log.Fatal("invalid replay subject")
	}
	// Stable replay ID makes retries of this command safe within the broker window.
	ack, err := js.Publish(ctx, entry.Subject, entry.Data, jetstream.WithMsgID(fmt.Sprintf("replay:%d", *seq)))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("published to %s sequence %d (duplicate=%t); archive retained\n", ack.Stream, ack.Sequence, ack.Duplicate)
}
