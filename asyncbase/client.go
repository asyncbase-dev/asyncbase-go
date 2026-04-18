// Package asyncbase is the official Go client for the AsyncBase queue API.
//
// Basic usage:
//
//	client := asyncbase.New("sk_live_...")
//	_, err := client.Send(ctx, "emails", map[string]any{"to": "a@b.com"}, nil)
//	if err != nil { log.Fatal(err) }
//
//	// Consume with auto-retry + DLQ:
//	msgs, err := client.Pull(ctx, "emails", asyncbase.PullOptions{Group: "workers"})
//	for _, m := range msgs {
//	  if err := handle(m.Payload); err != nil {
//	    m.Nack(ctx, nil)
//	  } else {
//	    m.Ack(ctx)
//	  }
//	}
package asyncbase

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const defaultBaseURL = "https://api.asyncbase.dev"

// Client is an AsyncBase API client. Safe for concurrent use.
type Client struct {
	apiKey  string
	baseURL string
	http    *http.Client
}

// Option configures a Client.
type Option func(*Client)

// WithBaseURL overrides the default https://api.asyncbase.dev endpoint.
func WithBaseURL(u string) Option {
	return func(c *Client) { c.baseURL = u }
}

// WithHTTPClient overrides the default http.Client (default 30s timeout).
func WithHTTPClient(h *http.Client) Option {
	return func(c *Client) { c.http = h }
}

// New creates a Client with the given API key.
// Panics if apiKey is empty.
func New(apiKey string, opts ...Option) *Client {
	if apiKey == "" {
		panic("asyncbase: API key is required (sk_live_... or sk_test_...)")
	}
	c := &Client{
		apiKey:  apiKey,
		baseURL: defaultBaseURL,
		http:    &http.Client{Timeout: 30 * time.Second},
	}
	for _, o := range opts {
		o(c)
	}
	c.baseURL = trimRight(c.baseURL, "/")
	return c
}

// Message is a queue message as returned by Pull.
type Message struct {
	ID             string         `json:"id"`
	Payload        map[string]any `json:"payload"`
	EnqueuedAt     time.Time      `json:"enqueued_at"`
	Attempts       int            `json:"attempts"`
	ReceiptHandle  string         `json:"receipt_handle"`
	Group          string         `json:"group"`
	Consumer       string         `json:"consumer"`
	VisibilityUntil time.Time     `json:"visibility_until"`

	// Bound by Pull so Ack/Nack/Heartbeat work directly on this message.
	client    *Client
	queueName string
}

// SendOptions tunes a single enqueue.
type SendOptions struct {
	IdempotencyKey string
	Delay          string // e.g. "5s", "10m", "2h"
	Retries        int    // default 3
	TTL            string // e.g. "7d"
	FifoGroup      string
	DedupeID       string // requires FifoGroup
}

// SendResponse is returned by Send.
type SendResponse struct {
	ID         string    `json:"id"`
	EnqueuedAt time.Time `json:"enqueued_at"`
	DeliverAt  *time.Time `json:"deliver_at,omitempty"`
	Deduped    bool      `json:"deduped,omitempty"`
}

// Send enqueues one message on the named queue.
func (c *Client) Send(ctx context.Context, queueName string, payload map[string]any, opts *SendOptions) (*SendResponse, error) {
	body := map[string]any{"payload": payload}
	var hdr http.Header
	if opts != nil {
		if opts.Delay != "" {
			body["delay"] = opts.Delay
		}
		if opts.Retries > 0 {
			body["retries"] = opts.Retries
		}
		if opts.TTL != "" {
			body["ttl"] = opts.TTL
		}
		if opts.FifoGroup != "" {
			body["fifo_group"] = opts.FifoGroup
		}
		if opts.DedupeID != "" {
			body["dedupe_id"] = opts.DedupeID
		}
		if opts.IdempotencyKey != "" {
			hdr = http.Header{}
			hdr.Set("Idempotency-Key", opts.IdempotencyKey)
		}
	}
	var out SendResponse
	err := c.do(ctx, "POST", "/v1/queues/"+url.PathEscape(queueName)+"/messages", hdr, body, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// PullOptions tunes a Pull call.
type PullOptions struct {
	Group             string // required
	Consumer          string // default: random
	BatchSize         int    // default 10, max 100
	WaitSeconds       int    // long-poll, max 20
	VisibilitySeconds int    // default 30
}

// Pull fetches up to BatchSize messages from the named queue. Messages come
// with bound Ack/Nack/Heartbeat methods.
func (c *Client) Pull(ctx context.Context, queueName string, opts PullOptions) ([]Message, error) {
	if opts.Group == "" {
		return nil, &Error{Code: "QUEUE_NAME_INVALID", Message: "PullOptions.Group is required"}
	}
	if opts.Consumer == "" {
		// Auto-generate a stable consumer id per call so heartbeat/nack target
		// the same consumer that pulled.
		b := make([]byte, 4)
		_, _ = rand.Read(b)
		opts.Consumer = "c-" + hex.EncodeToString(b)
	}
	q := url.Values{}
	q.Set("group", opts.Group)
	q.Set("consumer", opts.Consumer)
	if opts.BatchSize > 0 {
		q.Set("limit", strconv.Itoa(opts.BatchSize))
	}
	if opts.WaitSeconds > 0 {
		q.Set("wait", strconv.Itoa(opts.WaitSeconds))
	}
	if opts.VisibilitySeconds > 0 {
		q.Set("visibility_seconds", strconv.Itoa(opts.VisibilitySeconds))
	}

	var out struct {
		Messages []Message `json:"messages"`
	}
	path := "/v1/queues/" + url.PathEscape(queueName) + "/messages?" + q.Encode()
	if err := c.do(ctx, "GET", path, nil, nil, &out); err != nil {
		return nil, err
	}
	// API response doesn't echo group/consumer — bind them from the pull args
	// so Ack/Nack/Heartbeat know where to target.
	for i := range out.Messages {
		out.Messages[i].client = c
		out.Messages[i].queueName = queueName
		out.Messages[i].Group = opts.Group
		out.Messages[i].Consumer = opts.Consumer
	}
	return out.Messages, nil
}

// Consume returns a channel that yields messages until ctx is cancelled.
// Each cycle pulls a batch; when empty it sleeps idlePoll before retrying.
func (c *Client) Consume(ctx context.Context, queueName string, opts PullOptions, idlePoll time.Duration) (<-chan Message, <-chan error) {
	if idlePoll <= 0 {
		idlePoll = time.Second
	}
	msgs := make(chan Message, 16)
	errs := make(chan error, 1)
	go func() {
		defer close(msgs)
		defer close(errs)
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			batch, err := c.Pull(ctx, queueName, opts)
			if err != nil {
				errs <- err
				return
			}
			if len(batch) == 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(idlePoll):
				}
				continue
			}
			for _, m := range batch {
				select {
				case <-ctx.Done():
					return
				case msgs <- m:
				}
			}
		}
	}()
	return msgs, errs
}

// AckResponse — removing the message from the pending list.
type AckResponse struct {
	ID      string    `json:"id"`
	AckedAt time.Time `json:"acked_at"`
}

// Ack acknowledges a message by id + group.
func (c *Client) Ack(ctx context.Context, queueName, messageID, group string) (*AckResponse, error) {
	var out AckResponse
	path := "/v1/queues/" + url.PathEscape(queueName) + "/messages/" + url.PathEscape(messageID) + "/ack?group=" + url.QueryEscape(group)
	return &out, c.do(ctx, "POST", path, nil, nil, &out)
}

// NackResponse — negative ack: retry with backoff or DLQ.
type NackResponse struct {
	ID             string    `json:"id"`
	NackedAt       time.Time `json:"nacked_at"`
	MovedToDLQ     bool      `json:"moved_to_dlq,omitempty"`
	RetryAt        *time.Time `json:"retry_at,omitempty"`
	NextAttempt    int       `json:"next_attempt,omitempty"`
	BackoffMs      int       `json:"backoff_ms,omitempty"`
	Attempt        int       `json:"attempt,omitempty"`
	AlreadyHandled bool      `json:"already_handled,omitempty"`
}

// NackOptions tunes Nack.
type NackOptions struct {
	Group   string // required
	Attempt int    // optional — use message's own attempt count if 0
}

// Nack marks a message as failed; API applies exponential backoff or moves
// it to the DLQ based on the configured retry limit.
func (c *Client) Nack(ctx context.Context, queueName, messageID string, opts NackOptions) (*NackResponse, error) {
	q := url.Values{}
	q.Set("group", opts.Group)
	if opts.Attempt > 0 {
		q.Set("attempt", strconv.Itoa(opts.Attempt))
	}
	var out NackResponse
	path := "/v1/queues/" + url.PathEscape(queueName) + "/messages/" + url.PathEscape(messageID) + "/nack?" + q.Encode()
	return &out, c.do(ctx, "POST", path, nil, nil, &out)
}

// HeartbeatResponse — the server extended this message's visibility timeout.
type HeartbeatResponse struct {
	ID          string    `json:"id"`
	HeartbeatAt time.Time `json:"heartbeat_at"`
	Consumer    string    `json:"consumer"`
	Group       string    `json:"group"`
}

// Heartbeat extends a message's visibility timeout. Call this in long-running
// handlers so XAUTOCLAIM doesn't reclaim the message to another consumer.
func (c *Client) Heartbeat(ctx context.Context, queueName, messageID, group, consumer string) (*HeartbeatResponse, error) {
	q := url.Values{}
	q.Set("group", group)
	q.Set("consumer", consumer)
	var out HeartbeatResponse
	path := "/v1/queues/" + url.PathEscape(queueName) + "/messages/" + url.PathEscape(messageID) + "/heartbeat?" + q.Encode()
	return &out, c.do(ctx, "POST", path, nil, nil, &out)
}

// ─── Message-bound convenience methods ────────────────────────────────────
// Ack/Nack/Heartbeat on a Message use the queue + id + group/consumer
// from the pull that produced it. Returns an error if the Message wasn't
// produced by Pull/Consume on a real Client.

// Ack this message.
func (m *Message) Ack(ctx context.Context) (*AckResponse, error) {
	if m.client == nil {
		return nil, &Error{Code: "QUEUE_NAME_INVALID", Message: "Message not bound to a Client (use client.Pull)"}
	}
	return m.client.Ack(ctx, m.queueName, m.ID, m.Group)
}

// Nack this message.
func (m *Message) Nack(ctx context.Context, opts *NackOptions) (*NackResponse, error) {
	if m.client == nil {
		return nil, &Error{Code: "QUEUE_NAME_INVALID", Message: "Message not bound to a Client (use client.Pull)"}
	}
	n := NackOptions{Group: m.Group, Attempt: m.Attempts}
	if opts != nil {
		if opts.Group != "" {
			n.Group = opts.Group
		}
		if opts.Attempt > 0 {
			n.Attempt = opts.Attempt
		}
	}
	return m.client.Nack(ctx, m.queueName, m.ID, n)
}

// Heartbeat extends this message's visibility timeout.
func (m *Message) Heartbeat(ctx context.Context) (*HeartbeatResponse, error) {
	if m.client == nil {
		return nil, &Error{Code: "QUEUE_NAME_INVALID", Message: "Message not bound to a Client (use client.Pull)"}
	}
	return m.client.Heartbeat(ctx, m.queueName, m.ID, m.Group, m.Consumer)
}

// ─── internals ────────────────────────────────────────────────────────────

func (c *Client) do(ctx context.Context, method, path string, headers http.Header, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("asyncbase: marshal body: %w", err)
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "asyncbase-go/0.1.0")
	for k, vs := range headers {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("asyncbase: request: %w", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return fmt.Errorf("asyncbase: read body: %w", err)
	}
	if res.StatusCode >= 400 {
		var env struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
				Docs    string `json:"docs"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &env)
		if env.Error.Code == "" {
			env.Error.Code = fmt.Sprintf("HTTP_%d", res.StatusCode)
			env.Error.Message = string(raw)
		}
		return &Error{
			Code:      env.Error.Code,
			Message:   env.Error.Message,
			Docs:      env.Error.Docs,
			Status:    res.StatusCode,
			RequestID: res.Header.Get("X-Request-Id"),
		}
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("asyncbase: decode response: %w", err)
		}
	}
	return nil
}

func trimRight(s, cutset string) string {
	for len(s) > 0 && len(cutset) > 0 && s[len(s)-1] == cutset[0] {
		s = s[:len(s)-1]
	}
	return s
}
