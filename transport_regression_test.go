package aria2g

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type blockedWriteConn struct {
	net.Conn
	armed   atomic.Bool
	started chan struct{}
	release chan struct{}
}

func (c *blockedWriteConn) Write(data []byte) (int, error) {
	if c.armed.Swap(false) {
		close(c.started)
		<-c.release
	}

	return c.Conn.Write(data)
}

func newRPCWebSocketServer(t *testing.T, reply func([]byte) []byte) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			data = reply(data)
			if data != nil {
				if err := conn.Write(r.Context(), websocket.MessageText, data); err != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(server.Close)

	return server
}

func echoRPC(data []byte) []byte {
	var req request
	_ = json.Unmarshal(data, &req)
	data, _ = json.Marshal(response{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result:  json.RawMessage(`"ok"`),
	})

	return data
}

func TestWebSocketRejectsHandshakeRedirects(t *testing.T) {
	for _, secure := range []bool{false, true} {
		name := "different authority"
		if secure {
			name = "TLS downgrade"
		}
		t.Run(name, func(t *testing.T) {
			var redirected atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				redirected.Add(1)
				w.WriteHeader(http.StatusBadRequest)
			}))
			defer target.Close()
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
			})
			var source *httptest.Server
			if secure {
				source = httptest.NewTLSServer(handler)
			} else {
				source = httptest.NewServer(handler)
			}
			defer source.Close()
			var policyCalls atomic.Int32
			hc := source.Client()
			hc.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
				policyCalls.Add(1)

				return nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := DialWebSocketWithConfig(ctx, Config{
				Endpoint:   source.URL,
				Secret:     "test-secret",
				HTTPClient: hc,
			})
			if client != nil {
				_ = client.Close()
				t.Fatal("redirect unexpectedly established a connection")
			}
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusTemporaryRedirect {
				t.Fatalf("error = %v, want HTTP 307", err)
			}

			if redirected.Load() != 0 || policyCalls.Load() != 0 {
				t.Fatal("redirect target or caller policy was invoked")
			}
			_ = hc.CheckRedirect(nil, nil)
			if policyCalls.Load() != 1 {
				t.Fatal("constructor changed caller-owned HTTP client")
			}
		})
	}
}

func TestWebSocketCanceledCallsPreserveConnection(t *testing.T) {
	var received atomic.Int32
	server := newRPCWebSocketServer(t, func(data []byte) []byte {
		received.Add(1)

		return echoRPC(data)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialWebSocket(ctx, server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	canceled, stop := context.WithCancel(ctx)
	stop()
	var result string
	for range 300 {
		if err := client.Call(canceled, "mutate", &result); !errors.Is(err, context.Canceled) {
			t.Fatalf("Call error = %v", err)
		}

		if _, err := client.Batch(canceled, []MethodCall{{Method: "mutate"}}); !errors.Is(err, context.Canceled) {
			t.Fatalf("Batch error = %v", err)
		}
	}
	if err := client.Call(ctx, "getVersion", &result); err != nil {
		t.Fatal(err)
	}

	if received.Load() != 1 {
		t.Fatalf("server received %d requests, want only the healthy call", received.Load())
	}
}

func TestWebSocketCancellationWhileWaitingToWrite(t *testing.T) {
	var received atomic.Int32
	server := newRPCWebSocketServer(t, func(data []byte) []byte {
		received.Add(1)

		return echoRPC(data)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialWebSocket(ctx, server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.ws.writeSlot <- struct{}{}
	waiting, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	var result string
	err = client.Call(waiting, "mutate", &result)
	<-client.ws.writeSlot
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting call error = %v", err)
	}

	if err := client.Call(ctx, "getVersion", &result); err != nil {
		t.Fatal(err)
	}

	if received.Load() != 1 {
		t.Fatalf("server received %d requests, want 1", received.Load())
	}
}

func TestWebSocketCancellationWhileWaitingForResponse(t *testing.T) {
	received := make(chan struct{})
	server := newRPCWebSocketServer(t, func(data []byte) []byte {
		var req request
		_ = json.Unmarshal(data, &req)
		if req.Method == "aria2.slow" {
			close(received)

			return nil
		}

		return echoRPC(data)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialWebSocket(ctx, server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	slow, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		var result string
		done <- client.Call(slow, "slow", &result)
	}()
	select {
	case <-received:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var result string
	if err := client.Call(ctx, "getVersion", &result); err != nil {
		t.Fatal(err)
	}
}

func TestWebSocketCancellationDuringWrite(t *testing.T) {
	server := newRPCWebSocketServer(t, echoRPC)
	connections := make(chan *blockedWriteConn, 1)
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			var dialer net.Dialer
			conn, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			wrapped := &blockedWriteConn{
				Conn:    conn,
				started: make(chan struct{}),
				release: make(chan struct{}),
			}
			connections <- wrapped

			return wrapped, nil
		},
	}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialWebSocketWithConfig(ctx, Config{
		Endpoint: server.URL,
		HTTPClient: &http.Client{
			Transport: transport,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	conn := <-connections
	defer func() {
		select {
		case <-conn.release:
		default:
			close(conn.release)
		}
	}()
	conn.armed.Store(true)
	callCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		var result string
		done <- client.Call(callCtx, "getVersion", &result)
	}()
	select {
	case <-conn.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled writer error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("cancellation did not release caller")
	}
	close(conn.release)
	var result string
	if err := client.Call(ctx, "getVersion", &result); err != nil {
		t.Fatalf("healthy call after write cancellation: %v", err)
	}
}

func TestHTTPErrorEnvelopeValidation(t *testing.T) {
	for _, body := range []string{
		"proxy unavailable",
		`{"jsonrpc":"2.0","id":999,"error":{"code":1,"message":"bad"}}`,
		`{"jsonrpc":"1.0","id":1,"error":{"code":1,"message":"bad"}}`,
		`{"jsonrpc":"2.0","id":1,"result":"ok","error":{"code":1,"message":"bad"}}`,
		`{"jsonrpc":"2.0","id":1,"result":"ok"}`,
	} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			client, err := New(server.URL, "")
			if err != nil {
				t.Fatal(err)
			}
			var result string
			err = client.Call(context.Background(), "getVersion", &result)
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusBadRequest || httpErr.Body != body {
				t.Fatalf("error = %v, want HTTP error retaining body", err)
			}
		})
	}
}

func TestWebSocketBatchRejectsMalformedFrames(t *testing.T) {
	for _, kind := range []string{"duplicate", "extra", "missing", "unrelated", "empty", "single"} {
		t.Run(kind, func(t *testing.T) {
			server := newRPCWebSocketServer(t, func(data []byte) []byte {
				var requests []request
				_ = json.Unmarshal(data, &requests)
				first := response{
					JSONRPC: "2.0",
					ID:      requests[0].ID,
					Result:  json.RawMessage(`"ok"`),
				}
				second := first
				second.ID = requests[1].ID
				responses := []response{first, second}
				switch kind {
				case "duplicate":
					responses[1] = first
				case "extra":
					responses = append(responses, first)
				case "missing":
					responses = responses[:1]
				case "unrelated":
					responses[1].ID = 999
				case "empty":
					responses = []response{}
				case "single":
					data, _ = json.Marshal(first)

					return data
				}
				data, _ = json.Marshal(responses)

				return data
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := DialWebSocket(ctx, server.URL, "")
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			_, err = client.Batch(ctx, []MethodCall{
				{Method: "getVersion"},
				{Method: "getGlobalStat"},
			})
			if err == nil || errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "aria2g:") {
				t.Fatalf("error = %v, want prompt protocol rejection", err)
			}
		})
	}
}

func TestWebSocketBatchIgnoresCanceledReply(t *testing.T) {
	received := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		var canceledReply []byte
		for i := range 2 {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var requests []request
			_ = json.Unmarshal(data, &requests)
			responses := make([]response, len(requests))
			for j, req := range requests {
				responses[len(requests)-1-j] = response{
					JSONRPC: "2.0",
					ID:      req.ID,
					Result:  json.RawMessage(`"` + req.Method + `"`),
				}
			}
			data, _ = json.Marshal(responses)
			if i == 0 {
				canceledReply = data
				close(received)
				continue
			}

			if err := conn.Write(r.Context(), websocket.MessageText, canceledReply); err != nil {
				return
			}

			if err := conn.Write(r.Context(), websocket.MessageText, data); err != nil {
				return
			}
		}
		_, _, _ = conn.Read(r.Context())
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := DialWebSocket(ctx, server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	callCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := client.Batch(callCtx, []MethodCall{{Method: "canceled"}})
		done <- err
	}()
	select {
	case <-received:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	results, err := client.Batch(ctx, []MethodCall{
		{Method: "first"},
		{Method: "second"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"aria2.first", "aria2.second"} {
		var result string
		if err := results[i].Decode(&result); err != nil || result != want {
			t.Fatalf("result %d = %q, %v", i, result, err)
		}
	}
}

func TestWebSocketResponseLimitError(t *testing.T) {
	for _, batch := range []bool{false, true} {
		name := "call"
		if batch {
			name = "batch"
		}
		t.Run(name, func(t *testing.T) {
			server := newRPCWebSocketServer(t, func(_ []byte) []byte {
				return []byte(strings.Repeat("x", 65))
			})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := DialWebSocketWithConfig(ctx, Config{
				Endpoint:         server.URL,
				MaxResponseBytes: 64,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			var result string
			if batch {
				_, err = client.Batch(ctx, []MethodCall{{Method: "getVersion"}})
			} else {
				err = client.Call(ctx, "getVersion", &result)
			}
			if !errors.Is(err, ErrResponseTooLarge) || !errors.Is(err, websocket.ErrMessageTooBig) {
				t.Fatalf("error = %v, want both public and underlying size errors", err)
			}

			if err := client.Call(ctx, "getVersion", &result); !errors.Is(err, ErrResponseTooLarge) {
				t.Fatalf("closed client error = %v", err)
			}
		})
	}
}

func TestWebSocketBufferedNotificationsSurviveServerClose(t *testing.T) {
	const count = 5
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for i := range count {
			data, _ := json.Marshal(Notification{
				Method: NotificationDownloadComplete,
				Params: json.RawMessage(`[{"gid":"` + strconv.Itoa(i) + `"}]`),
			})
			if err := conn.Write(r.Context(), websocket.MessageText, data); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := DialWebSocketWithConfig(ctx, Config{
		Endpoint:           server.URL,
		NotificationBuffer: count,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	select {
	case <-client.ws.closed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := range count {
		select {
		case notification, ok := <-client.Notifications():
			event, err := notification.DecodeEvent()
			if !ok || err != nil || event.GID != strconv.Itoa(i) {
				t.Fatalf("event %d: open=%v event=%+v error=%v", i, ok, event, err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case _, ok := <-client.Notifications():
		if ok {
			t.Fatal("notification channel is still open")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
