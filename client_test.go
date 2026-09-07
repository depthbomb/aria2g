package aria2g

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestCallAddsTokenAndDecodes(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got request
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		if got.Method != "aria2.tellActive" || len(got.Params) != 2 || got.Params[0] != "token:secret" {
			t.Fatalf("unexpected request: %#v", got)
		}
		_ = json.NewEncoder(w).Encode(response{ID: got.ID, Result: json.RawMessage(`[{"gid":"abc","status":"active"}]`)})
	}))
	defer s.Close()
	c, err := New(s.URL, "secret")
	if err != nil {
		t.Fatal(err)
	}
	d, err := c.TellActive(context.Background(), []string{"gid"})
	if err != nil {
		t.Fatal(err)
	}
	if len(d) != 1 || d[0].GID != "abc" {
		t.Fatalf("unexpected result: %#v", d)
	}
}

func TestCallReturnsRPCError(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusBadRequest} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req request
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				w.WriteHeader(status)
				_ = json.NewEncoder(w).Encode(response{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error: &RPCError{
						Code:    1,
						Message: "bad",
						Data:    json.RawMessage(`{"detail":"failure"}`),
					},
				})
			}))
			defer s.Close()
			c, _ := New(s.URL, "")
			var out string
			err := c.Call(context.Background(), "aria2.nope", &out)
			var rpcErr *RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != 1 || rpcErr.Message != "bad" || string(rpcErr.Data) != `{"detail":"failure"}` {
				t.Fatalf("error = %#v, want structured RPC error", err)
			}
		})
	}
}

func TestMultiCallAddsToken(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got request
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		items := got.Params[0].([]any)
		item := items[0].(map[string]any)
		if item["methodName"] != "aria2.getVersion" || item["params"].([]any)[0] != "token:s" {
			t.Fatalf("bad multicall: %#v", item)
		}
		_ = json.NewEncoder(w).Encode(response{ID: got.ID, Result: json.RawMessage(`[[{"version":"1.0"}]]`)})
	}))
	defer s.Close()
	c, _ := New(s.URL, "s")
	result, err := c.MultiCall(context.Background(), []MethodCall{{Method: "getVersion"}})
	if err != nil || len(result) != 1 {
		t.Fatalf("result=%s err=%v", result, err)
	}
}

func TestOptionalParametersAreOmittedOrFilled(t *testing.T) {
	tests := []struct {
		name   string
		invoke func(*Client) error
		want   []any
		result json.RawMessage
	}{
		{
			name: "tell active nil keys",
			invoke: func(c *Client) error {
				_, err := c.TellActive(context.Background(), nil)
				return err
			},
			want:   nil,
			result: json.RawMessage(`[]`),
		},
		{
			name: "add URI position supplies empty options",
			invoke: func(c *Client) error {
				position := 2
				_, err := c.AddURI(context.Background(), []string{"https://example.com/a"}, nil, &position)
				return err
			},
			want:   []any{[]any{"https://example.com/a"}, map[string]any{}, float64(2)},
			result: json.RawMessage(`"gid"`),
		},
		{
			name: "add torrent omits all optionals",
			invoke: func(c *Client) error {
				_, err := c.AddTorrent(context.Background(), "torrent", nil, nil, nil)
				return err
			},
			want:   []any{"torrent"},
			result: json.RawMessage(`"gid"`),
		},
		{
			name: "change URI omits position",
			invoke: func(c *Client) error {
				_, err := c.ChangeURI(context.Background(), "gid", 1, nil, []string{"https://example.com"}, nil)
				return err
			},
			want:   []any{"gid", float64(1), []any{}, []any{"https://example.com"}},
			result: json.RawMessage(`[0,1]`),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var got struct {
					ID     uint64 `json:"id"`
					Params []any  `json:"params"`
				}
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
					t.Error(err)
					return
				}
				if !reflect.DeepEqual(got.Params, tt.want) {
					t.Errorf("params = %#v, want %#v", got.Params, tt.want)
				}
				_ = json.NewEncoder(w).Encode(response{JSONRPC: "2.0", ID: got.ID, Result: tt.result})
			}))
			defer server.Close()
			client, err := New(server.URL, "")
			if err != nil {
				t.Fatal(err)
			}
			if err := tt.invoke(client); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOptionsAcceptStringArrays(t *testing.T) {
	options := Options{"header": []string{"A: b", "C: d"}, "dir": "downloads"}
	if _, err := json.Marshal(options); err != nil {
		t.Fatal(err)
	}
}

func TestMultiCallDoesNotTokenizeSystemMethods(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got request
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		items := got.Params[0].([]any)
		systemCall := items[0].(map[string]any)
		if params := systemCall["params"].([]any); len(params) != 0 {
			t.Errorf("system params = %#v, want no token", params)
		}
		_ = json.NewEncoder(w).Encode(response{JSONRPC: "2.0", ID: got.ID, Result: json.RawMessage(`[[["system.listMethods"]]]`)})
	}))
	defer server.Close()
	client, _ := New(server.URL, "secret")
	if _, err := client.MultiCall(context.Background(), []MethodCall{{Method: "system.listMethods"}}); err != nil {
		t.Fatal(err)
	}
}

func TestBatchRestoresOrderAndKeepsPerCallErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got []request
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		_ = json.NewEncoder(w).Encode([]response{
			{JSONRPC: "2.0", ID: got[1].ID, Error: &RPCError{Code: 1, Message: "bad"}},
			{JSONRPC: "2.0", ID: got[0].ID, Result: json.RawMessage(`{"version":"1.37.0"}`)},
		})
	}))
	defer server.Close()
	client, _ := New(server.URL, "")
	results, err := client.Batch(context.Background(), []MethodCall{{Method: "getVersion"}, {Method: "noSuchMethod"}})
	if err != nil {
		t.Fatal(err)
	}
	var version Version
	if err := results[0].Decode(&version); err != nil || version.Version != "1.37.0" {
		t.Fatalf("version=%#v err=%v", version, err)
	}
	var ignored string
	if err := results[1].Decode(&ignored); err == nil {
		t.Fatal("expected per-call RPC error")
	}
}

func TestBatchResponseValidation(t *testing.T) {
	requests := []request{{ID: 1}, {ID: 2}}
	valid := func(id uint64) response {
		return response{JSONRPC: "2.0", ID: id, Result: json.RawMessage(`"ok"`)}
	}
	tests := []struct {
		name      string
		responses []response
		wantError string
	}{
		{name: "wrong count", responses: []response{valid(1)}, wantError: "1 batch responses for 2 requests"},
		{name: "duplicate ID", responses: []response{valid(1), valid(1)}, wantError: "duplicate response ID 1"},
		{name: "unexpected ID", responses: []response{valid(1), valid(3)}, wantError: "unexpected response ID 3"},
		{name: "wrong version", responses: []response{valid(1), {JSONRPC: "1.0", ID: 2, Result: json.RawMessage(`"ok"`)}}, wantError: "unsupported JSON-RPC version"},
		{name: "missing result", responses: []response{valid(1), {JSONRPC: "2.0", ID: 2}}, wantError: "neither result nor error"},
		{name: "result and error", responses: []response{valid(1), {JSONRPC: "2.0", ID: 2, Result: json.RawMessage(`"ok"`), Error: &RPCError{Code: 1}}}, wantError: "both result and error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := orderBatchResults(requests, tt.responses)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("error = %v, want containing %q", err, tt.wantError)
			}
		})
	}
}

func TestEndpointNormalizationPreservesQuery(t *testing.T) {
	client, err := New("https://example.com/base/?key=value", "")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := client.Endpoint(), "https://example.com/base/jsonrpc?key=value"; got != want {
		t.Fatalf("endpoint = %q, want %q", got, want)
	}
}

func TestResponseLimitAndIDValidation(t *testing.T) {
	t.Run("limit", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(strings.Repeat("x", 100)))
		}))
		defer server.Close()
		client, err := NewWithConfig(Config{Endpoint: server.URL, MaxResponseBytes: 10})
		if err != nil {
			t.Fatal(err)
		}
		var result string
		if err := client.Call(context.Background(), "getVersion", &result); !errors.Is(err, ErrResponseTooLarge) {
			t.Fatalf("error = %v, want ErrResponseTooLarge", err)
		}
	})
	t.Run("id", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(response{JSONRPC: "2.0", ID: 999, Result: json.RawMessage(`"ok"`)})
		}))
		defer server.Close()
		client, _ := New(server.URL, "")
		var result string
		if err := client.Call(context.Background(), "getVersion", &result); err == nil || !strings.Contains(err.Error(), "response ID") {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestCallRejectsInvalidResultBeforeRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := New(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}

	var typedNil *string
	for _, result := range []any{"not a pointer", typedNil, nil} {
		if err := client.Call(context.Background(), "changeGlobalOption", result, Options{}); err == nil {
			t.Fatalf("Call accepted result %#v", result)
		}
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("invalid calls made %d requests", got)
	}
}

func TestCallDoesNotReplaySecretOnRedirect(t *testing.T) {
	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()

	client, err := New(source.URL, "top-secret")
	if err != nil {
		t.Fatal(err)
	}
	var result string
	err = client.Call(context.Background(), "getVersion", &result)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("error = %v, want HTTP 307", err)
	}
	if got := redirected.Load(); got != 0 {
		t.Fatalf("redirect target received %d secret-bearing requests", got)
	}
}

func TestRejectsResponseWithResultAndError(t *testing.T) {
	t.Run("single", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req request
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + fmt.Sprint(req.ID) + `,"result":"ok","error":{"code":1,"message":"bad"}}`))
		}))
		defer server.Close()
		client, _ := New(server.URL, "")
		var result string
		if err := client.Call(context.Background(), "getVersion", &result); err == nil || !strings.Contains(err.Error(), "both result and error") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("batch", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var reqs []request
			if err := json.NewDecoder(r.Body).Decode(&reqs); err != nil {
				t.Fatal(err)
			}
			_, _ = fmt.Fprintf(w, `[{"jsonrpc":"2.0","id":%d,"result":"ok","error":{"code":1,"message":"bad"}}]`, reqs[0].ID)
		}))
		defer server.Close()
		client, _ := New(server.URL, "")
		if _, err := client.Batch(context.Background(), []MethodCall{{Method: "getVersion"}}); err == nil || !strings.Contains(err.Error(), "both result and error") {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestReadLimitedMaxInt64(t *testing.T) {
	got, err := readLimited(strings.NewReader("response"), math.MaxInt64)
	if err != nil || string(got) != "response" {
		t.Fatalf("readLimited = %q, %v", got, err)
	}
}

func TestWebSocketCallAndNotification(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		_, data, err := conn.Read(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		var got request
		if err := json.Unmarshal(data, &got); err != nil {
			t.Error(err)
			return
		}
		if err := conn.Write(context.Background(), websocket.MessageText, []byte(`{"jsonrpc":"2.0","method":"aria2.onDownloadStart","params":[{"gid":"abc"}]}`)); err != nil {
			t.Error(err)
			return
		}
		responseData, _ := json.Marshal(response{JSONRPC: "2.0", ID: got.ID, Result: json.RawMessage(`{"version":"1.37.0"}`)})
		if err := conn.Write(context.Background(), websocket.MessageText, responseData); err != nil {
			t.Error(err)
			return
		}
		// Keep the server side alive until the client closes it.
		_, _, _ = conn.Read(context.Background())
	}))
	defer server.Close()

	client, err := DialWebSocket(context.Background(), server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	version, err := client.GetVersion(context.Background())
	if err != nil || version.Version != "1.37.0" {
		t.Fatalf("version=%#v err=%v", version, err)
	}
	select {
	case notification := <-client.Notifications():
		event, err := notification.DecodeEvent()
		if err != nil || notification.Method != NotificationDownloadStart || event.GID != "abc" {
			t.Fatalf("notification=%#v event=%#v err=%v", notification, event, err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for notification")
	}
}

func TestWebSocketRoutePreservesResultAndError(t *testing.T) {
	const id = uint64(1)
	responses := make(chan response, 1)
	transport := &wsTransport{
		pending: make(map[uint64]chan response),
		closed:  make(chan struct{}),
	}
	if err := transport.register(id, responses); err != nil {
		t.Fatal(err)
	}
	if err := transport.route([]byte(`{"jsonrpc":"2.0","id":1,"result":"ok","error":{"code":1,"message":"bad"}}`)); err != nil {
		t.Fatal(err)
	}
	var result string
	if err := decodeResponse(id, <-responses, &result); err == nil || !strings.Contains(err.Error(), "both result and error") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWebSocketBatchAllowsLeadingWhitespace(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		_, data, err := conn.Read(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		var requests []request
		if err := json.Unmarshal(data, &requests); err != nil {
			t.Error(err)
			return
		}
		payload, _ := json.Marshal([]response{{JSONRPC: "2.0", ID: requests[0].ID, Result: json.RawMessage(`{"version":"1.37.0"}`)}})
		if err := conn.Write(context.Background(), websocket.MessageText, append([]byte(" \r\n\t"), payload...)); err != nil {
			t.Error(err)
		}
		_, _, _ = conn.Read(context.Background())
	}))
	defer server.Close()

	client, err := DialWebSocket(context.Background(), server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	results, err := client.Batch(context.Background(), []MethodCall{{Method: "getVersion"}})
	if err != nil {
		t.Fatal(err)
	}
	var version Version
	if err := results[0].Decode(&version); err != nil || version.Version != "1.37.0" {
		t.Fatalf("version=%#v err=%v", version, err)
	}
}

func TestWebSocketConcurrentCalls(t *testing.T) {
	const callCount = 32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		requests := make([]request, callCount)
		for i := range requests {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				t.Error(err)
				return
			}
			if err := json.Unmarshal(data, &requests[i]); err != nil {
				t.Error(err)
				return
			}
		}
		for _, request := range slices.Backward(requests) {
			result, _ := json.Marshal(request.Params[0])
			data, _ := json.Marshal(response{JSONRPC: "2.0", ID: request.ID, Result: result})
			if err := conn.Write(context.Background(), websocket.MessageText, data); err != nil {
				t.Error(err)
				return
			}
		}
		_, _, _ = conn.Read(context.Background())
	}))
	defer server.Close()

	client, err := DialWebSocket(context.Background(), server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var wg sync.WaitGroup
	errs := make(chan error, callCount)
	for i := range callCount {
		wg.Add(1)
		go func(want int) {
			defer wg.Done()
			var got int
			if err := client.Call(context.Background(), "echo", &got, want); err != nil {
				errs <- err
				return
			}
			if got != want {
				errs <- fmt.Errorf("result = %d, want %d", got, want)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestWebSocketCloseUnblocksPendingCall(t *testing.T) {
	requestRead := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		if _, _, err := conn.Read(context.Background()); err != nil {
			t.Error(err)
			return
		}
		close(requestRead)
		_, _, _ = conn.Read(context.Background())
	}))
	defer server.Close()

	client, err := DialWebSocket(context.Background(), server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	callDone := make(chan error, 1)
	go func() {
		var version Version
		callDone <- client.Call(context.Background(), "getVersion", &version)
	}()
	select {
	case <-requestRead:
	case <-time.After(time.Second):
		t.Fatal("server did not receive request")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-callDone:
		if !errors.Is(err, ErrClientClosed) {
			t.Fatalf("pending call error = %v, want ErrClientClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pending call did not unblock")
	}
	var version Version
	if err := client.Call(context.Background(), "getVersion", &version); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("call after Close = %v, want ErrClientClosed", err)
	}
}

func TestNotificationBufferOverflowClosesTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		_, requestData, err := conn.Read(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		var req request
		if err := json.Unmarshal(requestData, &req); err != nil {
			t.Error(err)
			return
		}
		for range 3 {
			if err := conn.Write(context.Background(), websocket.MessageText, []byte(`{"jsonrpc":"2.0","method":"aria2.onDownloadStart","params":[{"gid":"abc"}]}`)); err != nil {
				return
			}
		}
		responseData, _ := json.Marshal(response{JSONRPC: "2.0", ID: req.ID, Result: json.RawMessage(`{"version":"1.37.0"}`)})
		_ = conn.Write(context.Background(), websocket.MessageText, responseData)
		_, _, _ = conn.Read(context.Background())
	}))
	defer server.Close()

	client, err := DialWebSocketWithConfig(context.Background(), Config{Endpoint: server.URL, NotificationBuffer: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.GetVersion(ctx); err != nil && !errors.Is(err, ErrNotificationOverflow) {
		t.Fatalf("call error = %v, want success or ErrNotificationOverflow", err)
	}
	select {
	case <-client.ws.closed:
	case <-time.After(time.Second):
		t.Fatal("notification overflow did not close transport")
	}
	if _, err := client.GetVersion(context.Background()); !errors.Is(err, ErrNotificationOverflow) {
		t.Fatalf("call after overflow = %v, want ErrNotificationOverflow", err)
	}
}
