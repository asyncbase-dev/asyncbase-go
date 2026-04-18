package asyncbase

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSend(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/queues/emails/messages" {
			t.Errorf("path=%s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer sk_test_abc" {
			t.Errorf("auth=%s", r.Header.Get("Authorization"))
		}
		if r.Header.Get("Idempotency-Key") != "idem-1" {
			t.Errorf("idem=%s", r.Header.Get("Idempotency-Key"))
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["delay"] != "5s" {
			t.Errorf("delay=%v", body["delay"])
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":          "msg_1",
			"enqueued_at": "2026-04-18T00:00:00Z",
		})
	}))
	defer srv.Close()

	c := New("sk_test_abc", WithBaseURL(srv.URL))
	ctx := context.Background()
	res, err := c.Send(ctx, "emails", map[string]any{"to": "a@b.com"}, &SendOptions{
		IdempotencyKey: "idem-1",
		Delay:          "5s",
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.ID != "msg_1" {
		t.Fatalf("id=%s", res.ID)
	}
}

func TestSendErrorEnvelope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(413)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"code":    "PAYLOAD_TOO_LARGE",
				"message": "Payload exceeds 256KB",
				"docs":    "https://asyncbase.dev/docs/errors/PAYLOAD_TOO_LARGE",
			},
		})
	}))
	defer srv.Close()

	c := New("sk_test_abc", WithBaseURL(srv.URL))
	_, err := c.Send(context.Background(), "emails", map[string]any{}, nil)
	if err == nil {
		t.Fatal("expected error")
	}
	if !IsCode(err, "PAYLOAD_TOO_LARGE") {
		t.Fatalf("unexpected: %v", err)
	}
}

func TestPullAndAck(t *testing.T) {
	var acked bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"messages": []map[string]any{
					{
						"id":               "msg_1",
						"payload":          map[string]any{"k": "v"},
						"enqueued_at":      "2026-04-18T00:00:00Z",
						"attempts":         1,
						"receipt_handle":   "rcpt_1",
						"group":            "workers",
						"consumer":         "c1",
						"visibility_until": "2026-04-18T00:00:30Z",
					},
				},
			})
			return
		}
		// POST /ack
		acked = true
		w.WriteHeader(200)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "msg_1", "acked_at": "2026-04-18T00:00:05Z"})
	}))
	defer srv.Close()

	c := New("sk_test_abc", WithBaseURL(srv.URL))
	ctx := context.Background()
	msgs, err := c.Pull(ctx, "emails", PullOptions{Group: "workers", BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("got %d msgs", len(msgs))
	}
	if _, err := msgs[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if !acked {
		t.Fatal("ack handler not hit")
	}
}

func TestConsumeCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"messages": []any{}})
	}))
	defer srv.Close()

	c := New("sk_test_abc", WithBaseURL(srv.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	msgs, errs := c.Consume(ctx, "emails", PullOptions{Group: "g"}, 30*time.Millisecond)
	// Drain until channels close.
	for msgs != nil || errs != nil {
		select {
		case _, ok := <-msgs:
			if !ok {
				msgs = nil
			}
		case _, ok := <-errs:
			if !ok {
				errs = nil
			}
		}
	}
}
