// Live end-to-end test of the Go SDK against a running API.
//
// Run:
//   ASYNCBASE_KEY=sk_test_local_dev_key ASYNCBASE_BASE_URL=http://localhost:3000 \
//     go run ./cmd/e2e

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/asyncbase-dev/asyncbase-go/asyncbase"
)

func main() {
	key := os.Getenv("ASYNCBASE_KEY")
	if key == "" {
		log.Fatal("ASYNCBASE_KEY required")
	}
	base := os.Getenv("ASYNCBASE_BASE_URL")
	if base == "" {
		base = "https://api.asyncbase.dev"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	queueName := "go-e2e-" + hex.EncodeToString(b)
	group := "go-e2e-workers"

	c := asyncbase.New(key, asyncbase.WithBaseURL(base))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Prime consumer group BEFORE sending.
	if _, err := c.Pull(ctx, queueName, asyncbase.PullOptions{Group: group, WaitSeconds: 0}); err != nil {
		log.Fatalf("prime pull: %v", err)
	}
	fmt.Printf("→ prime %s ok\n", group)

	ids := make([]string, 0, 3)
	for i := 1; i <= 3; i++ {
		r, err := c.Send(ctx, queueName, map[string]any{"i": i, "ts": time.Now().UnixMilli()}, nil)
		if err != nil {
			log.Fatalf("send #%d: %v", i, err)
		}
		ids = append(ids, r.ID)
		fmt.Printf("  sent %s\n", r.ID)
	}

	seen := map[string]bool{}
	deadline := time.Now().Add(10 * time.Second)
	for len(seen) < 3 && time.Now().Before(deadline) {
		msgs, err := c.Pull(ctx, queueName, asyncbase.PullOptions{Group: group, BatchSize: 10, WaitSeconds: 2})
		if err != nil {
			log.Fatalf("pull: %v", err)
		}
		for _, m := range msgs {
			if seen[m.ID] {
				continue
			}
			if _, err := m.Ack(ctx); err != nil {
				log.Fatalf("ack %s: %v", m.ID, err)
			}
			seen[m.ID] = true
			fmt.Printf("  acked %s\n", m.ID)
		}
	}
	if len(seen) != 3 {
		log.Fatalf("FAIL: missing messages (seen=%d)", len(seen))
	}
	fmt.Println("✓ Go SDK e2e complete")
}
