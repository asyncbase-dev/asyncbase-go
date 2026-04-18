# asyncbase-go

Official Go SDK for [AsyncBase](https://asyncbase.dev) — Redis-grade queues
with Supabase-grade DX.

```bash
go get github.com/asyncbase-dev/asyncbase-go
```

## Quickstart

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/asyncbase-dev/asyncbase-go/asyncbase"
)

func main() {
	c := asyncbase.New(os.Getenv("ASYNCBASE_KEY"))
	ctx := context.Background()

	// Enqueue
	_, err := c.Send(ctx, "emails", map[string]any{
		"to":      "jane@example.com",
		"subject": "hello",
	}, &asyncbase.SendOptions{Delay: "30s"})
	if err != nil { log.Fatal(err) }

	// Consume with auto-retry + DLQ (streaming)
	msgs, errs := c.Consume(ctx, "emails",
		asyncbase.PullOptions{Group: "workers", BatchSize: 10, VisibilitySeconds: 60},
		time.Second,
	)
	for {
		select {
		case m, ok := <-msgs:
			if !ok { return }
			if err := handle(m.Payload); err != nil {
				m.Nack(ctx, nil) // exp-backoff, DLQ after max retries
			} else {
				m.Ack(ctx)
			}
		case err := <-errs:
			log.Printf("consume error: %v", err)
			return
		}
	}
}

func handle(payload map[string]any) error {
	// your logic here
	return nil
}
```

## Features

- `Send`, `Pull`, `Ack`, `Nack`, `Heartbeat` covering every API verb
- Bound convenience methods on `Message`: `m.Ack(ctx)`, `m.Nack(ctx, nil)`, `m.Heartbeat(ctx)`
- `Consume` returns Go-idiomatic `<-chan Message`, `<-chan error`
- Idempotency keys, FIFO dedup, delayed delivery, retry/TTL overrides
- Typed error envelopes with `IsCode(err, "RATE_LIMITED")` helpers
- Zero dependencies beyond the stdlib
- `context.Context` everywhere — clean cancellation + deadlines

## Error handling

```go
_, err := c.Send(ctx, "emails", payload, nil)
if asyncbase.IsCode(err, "PAYLOAD_TOO_LARGE") { /* handle */ }
if asyncbase.IsCode(err, "RATE_LIMITED")     { /* back off */ }
```

Every `*asyncbase.Error` carries the `Code`, `Message`, `Docs` URL,
HTTP status, and `X-Request-Id` for support tickets.

## License

MIT
