package aria2g

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// cancelOnRecheckContext cancels between acquiring the write slot and checking
// cancellation again, without relying on scheduler timing.
type cancelOnRecheckContext struct {
	context.Context
	cancel context.CancelFunc
	checks atomic.Int32
}

type failingWriteConn struct {
	net.Conn
	armed atomic.Bool
}

func (ctx *cancelOnRecheckContext) Err() error {
	if ctx.checks.Add(1) == 2 {
		ctx.cancel()
	}

	return ctx.Context.Err()
}

func (conn *failingWriteConn) Write(data []byte) (int, error) {
	if conn.armed.Load() {
		return 0, io.ErrClosedPipe
	}

	return conn.Conn.Write(data)
}

func TestHTTPTransportFailures(t *testing.T) {
	ctx := context.Background()
	client, err := New("", "")
	if err != nil {
		t.Fatal(err)
	}
	var out string
	err = client.Call(ctx, "addUri", &out, make(chan int))
	var unsupported *json.UnsupportedTypeError
	if !errors.As(err, &unsupported) {
		t.Fatalf("encoding error = %v", err)
	}

	// Exercise the request-construction error boundary independently of URL normalization.
	client.endpoint = "http://%zz"
	err = client.Call(ctx, "getVersion", &out)
	if err == nil || !strings.Contains(err.Error(), "create request") {
		t.Fatalf("request error = %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{`)
	}))
	defer server.Close()
	client, err = New(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	err = client.Call(ctx, "getVersion", &out)
	var syntax *json.SyntaxError
	if !errors.As(err, &syntax) || !strings.Contains(err.Error(), "decode response") {
		t.Fatalf("response error = %v", err)
	}

	_, err = client.MultiCall(ctx, []MethodCall{
		{Method: "getVersion"},
	})
	if !errors.As(err, &syntax) {
		t.Fatalf("multicall error = %v", err)
	}

	_, err = readLimited(failingResponseReader{}, 64)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("read error = %v", err)
	}

	err = decodeResponse(1, response{ID: 1}, &out)
	if err == nil || !strings.Contains(err.Error(), "neither result nor error") {
		t.Fatalf("empty envelope error = %v", err)
	}

	for _, params := range []string{`[]`, `null`, `[{"gid":"one"},{"gid":"two"}]`} {
		notification := Notification{Params: json.RawMessage(params)}
		_, err := notification.DecodeEvent()
		if err == nil || !strings.Contains(err.Error(), "want 1") {
			t.Fatalf("event count error for %s = %v", params, err)
		}
	}
}

func TestWebSocketDialTransportFailure(t *testing.T) {
	client, err := DialWebSocketWithConfig(context.Background(), Config{
		HTTPClient: &http.Client{
			Transport: failingRoundTripper{err: io.ErrClosedPipe},
		},
	})
	if client != nil || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("dial = %v, %v", client, err)
	}
}

func TestWebSocketEncodingFailureReleasesPendingRequests(t *testing.T) {
	server := newRPCWebSocketServer(t, echoRPC)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialWebSocket(ctx, server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var out string
	err = client.Call(ctx, "addUri", &out, make(chan int))
	var unsupported *json.UnsupportedTypeError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Call encoding error = %v", err)
	}

	_, err = client.Batch(ctx, []MethodCall{
		{
			Method: "addUri",
			Params: []any{make(chan int)},
		},
	})
	if !errors.As(err, &unsupported) {
		t.Fatalf("Batch encoding error = %v", err)
	}
	client.ws.mu.Lock()
	pending := len(client.ws.pending) + len(client.ws.batches)
	client.ws.mu.Unlock()
	if pending != 0 {
		t.Fatalf("encoding failures left %d pending requests", pending)
	}

	if err := client.Call(ctx, "getVersion", &out); err != nil || out != "ok" {
		t.Fatalf("subsequent call = %q, %v", out, err)
	}

	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = client.Batch(ctx, []MethodCall{
		{Method: "getVersion"},
	})
	if !errors.Is(err, ErrClientClosed) {
		t.Fatalf("closed batch error = %v", err)
	}
}

func TestWebSocketRejectsInvalidMessages(t *testing.T) {
	tests := []struct {
		name string
		kind websocket.MessageType
		data string
		want string
	}{
		{
			name: "binary",
			kind: websocket.MessageBinary,
			data: `{}`,
			want: "non-text",
		},
		{
			name: "empty",
			kind: websocket.MessageText,
			data: " \n\t ",
			want: "empty WebSocket message",
		},
		{
			name: "invalid batch JSON",
			kind: websocket.MessageText,
			data: `[`,
			want: "decode WebSocket batch",
		},
		{
			name: "invalid JSON",
			kind: websocket.MessageText,
			data: `{`,
			want: "decode WebSocket message",
		},
		{
			name: "missing ID and method",
			kind: websocket.MessageText,
			data: `{}`,
			want: "neither id nor method",
		},
		{
			name: "batch for single call",
			kind: websocket.MessageText,
			data: `[{"id":1,"result":"ok"}]`,
			want: "single-call ID",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, nil)
				if err != nil {
					return
				}
				defer conn.CloseNow()
				if _, _, err := conn.Read(r.Context()); err != nil {
					return
				}

				if err := conn.Write(r.Context(), tt.kind, []byte(tt.data)); err != nil {
					t.Error(err)
					return
				}
				_, _, _ = conn.Read(r.Context())
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client, err := DialWebSocket(ctx, server.URL, "")
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			var out string
			err = client.Call(ctx, "getVersion", &out)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("call error = %v, want %s", err, tt.want)
			}

			if err := client.Call(ctx, "getVersion", &out); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("subsequent call lost transport failure: %v", err)
			}
		})
	}
}

func TestWebSocketWriteCancellationReleasesSlot(t *testing.T) {
	ws := &wsTransport{
		writeSlot: make(chan struct{}, 1),
		closed:    make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ws.write(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled write = %v", err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	recheck := &cancelOnRecheckContext{
		Context: ctx,
		cancel:  cancel,
	}
	if err := ws.write(recheck, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation after slot acquisition = %v", err)
	}

	if len(ws.writeSlot) != 0 {
		t.Fatal("canceled write did not release slot")
	}
}

func TestWebSocketClosedTransportFallback(t *testing.T) {
	ws := &wsTransport{
		writeSlot:     make(chan struct{}, 1),
		closed:        make(chan struct{}),
		notifications: make(chan Notification, 1),
	}
	ws.finish(nil)
	if err := ws.register(1, make(chan response, 1)); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("register error = %v", err)
	}
	// Occupy the slot so the closed-transport branch is the only selectable case.
	ws.writeSlot <- struct{}{}
	if err := ws.write(context.Background(), nil); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("queued write error = %v", err)
	}

	if err := ws.route([]byte(`{"method":"aria2.onDownloadStart","params":[{"gid":"one"}]}`)); err != nil {
		t.Fatal(err)
	}

	if len(ws.notifications) != 0 {
		t.Fatal("closed transport delivered a notification")
	}
}

func TestWebSocketWriteFailureClosesTransport(t *testing.T) {
	server := newRPCWebSocketServer(t, echoRPC)
	connections := make(chan *failingWriteConn, 1)
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			var dialer net.Dialer
			conn, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			wrapped := &failingWriteConn{Conn: conn}
			connections <- wrapped

			return wrapped, nil
		},
	}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialWebSocketWithConfig(ctx, Config{
		Endpoint:   server.URL,
		HTTPClient: &http.Client{Transport: transport},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	conn := <-connections
	conn.armed.Store(true)
	var out string
	err = client.Call(ctx, "getVersion", &out)
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write failure = %v", err)
	}

	err = client.Call(ctx, "getVersion", &out)
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("subsequent call lost write failure: %v", err)
	}
}
