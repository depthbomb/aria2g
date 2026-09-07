package aria2g

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type failingRoundTripper struct {
	err error
}

func (rt failingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, rt.err
}

func TestConstructorsRejectInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{
			name: "invalid URL",
			cfg:  Config{Endpoint: "http://%zz"},
			want: "invalid endpoint",
		},
		{
			name: "missing host",
			cfg:  Config{Endpoint: "/jsonrpc"},
			want: "invalid endpoint",
		},
		{
			name: "unsupported scheme",
			cfg:  Config{Endpoint: "ftp://localhost"},
			want: "scheme",
		},
		{
			name: "fragment",
			cfg:  Config{Endpoint: "http://localhost/#fragment"},
			want: "fragment",
		},
		{
			name: "negative timeout",
			cfg:  Config{Timeout: -time.Second},
			want: "Timeout",
		},
		{
			name: "negative response limit",
			cfg:  Config{MaxResponseBytes: -1},
			want: "MaxResponseBytes",
		},
		{
			name: "incompatible TLS transport",
			cfg: Config{
				HTTPClient: &http.Client{Transport: failingRoundTripper{err: io.ErrClosedPipe}},
				TLSConfig:  &tls.Config{MinVersion: tls.VersionTLS12},
			},
			want: "TLSConfig",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewWithConfig(tt.cfg)
			if client != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("HTTP constructor = %v, %v; want %s error", client, err, tt.want)
			}
			client, err = DialWebSocketWithConfig(context.Background(), tt.cfg)
			if client != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("WebSocket constructor = %v, %v; want %s error", client, err, tt.want)
			}
		})
	}
	//lint:ignore SA1012 Verify that the public constructor rejects a nil context.
	client, err := DialWebSocketWithConfig(nil, Config{})
	if client != nil || err == nil || !strings.Contains(err.Error(), "nil context") {
		t.Fatalf("nil context = %v, %v", client, err)
	}
	client, err = DialWebSocketWithConfig(context.Background(), Config{NotificationBuffer: -1})
	if client != nil || err == nil || !strings.Contains(err.Error(), "NotificationBuffer") {
		t.Fatalf("negative buffer = %v, %v", client, err)
	}
}

func TestTLSConfigurationIsCloned(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}

		if err := json.NewEncoder(w).Encode(response{
			ID:     req.ID,
			Result: json.RawMessage(`{"version":"test"}`),
		}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	tlsConfig := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	for _, transport := range []*http.Transport{nil, http.DefaultTransport.(*http.Transport).Clone()} {
		base := &http.Client{Timeout: time.Second}
		if transport != nil {
			base.Transport = transport
		}
		client, err := NewWithConfig(Config{
			Endpoint:   server.URL,
			HTTPClient: base,
			TLSConfig:  tlsConfig,
			Timeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		cloned := client.http.Transport.(*http.Transport)
		t.Cleanup(cloned.CloseIdleConnections)
		if client.http == base || base.Timeout != time.Second || client.http.Timeout != 2*time.Second || cloned == transport || cloned.TLSClientConfig == tlsConfig {
			t.Fatal("constructor did not isolate caller-owned configuration")
		}
		cloned.TLSClientConfig.ServerName = "example.com"
		if tlsConfig.ServerName != "" {
			t.Fatal("TLS configuration mutation leaked to caller")
		}
		cloned.TLSClientConfig.ServerName = ""
		version, err := client.GetVersion(context.Background())
		if err != nil || version.Version != "test" {
			t.Fatalf("TLS call = %+v, %v", version, err)
		}
	}
}

func TestClientValidationDoesNotSendRequests(t *testing.T) {
	client, err := NewWithConfig(Config{
		HTTPClient: &http.Client{Transport: failingRoundTripper{err: errors.New("unexpected network request")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var nilClient *Client
	var out string
	tests := []struct {
		name   string
		invoke func() error
		want   string
	}{
		{
			name: "nil call context",
			want: "nil context",
			invoke: func() error {
				//lint:ignore SA1012 Verify that Call rejects a nil context before sending a request.
				return client.Call(nil, "getVersion", &out)
			},
		},
		{
			name: "nil client",
			want: "nil client",
			invoke: func() error {
				return nilClient.Call(ctx, "getVersion", &out)
			},
		},
		{
			name: "empty method",
			want: "empty method",
			invoke: func() error {
				return client.Call(ctx, "", &out)
			},
		},
		{
			name: "nil batch context",
			want: "nil context",
			invoke: func() error {
				//lint:ignore SA1012 Verify that Batch rejects a nil context before sending a request.
				_, err := client.Batch(nil, nil)

				return err
			},
		},
		{
			name: "nil batch client",
			want: "nil client",
			invoke: func() error {
				_, err := nilClient.Batch(ctx, nil)

				return err
			},
		},
		{
			name: "empty batch method",
			want: "batch call 1",
			invoke: func() error {
				_, err := client.Batch(ctx, []MethodCall{{Method: "getVersion"}, {}})

				return err
			},
		},
		{
			name: "nil multicall client",
			want: "nil client",
			invoke: func() error {
				_, err := nilClient.MultiCall(ctx, nil)

				return err
			},
		},
		{
			name: "empty multicall method",
			want: "call 0",
			invoke: func() error {
				_, err := client.MultiCall(ctx, []MethodCall{{}})

				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.invoke()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %s", err, tt.want)
			}
		})
	}
	results, err := client.Batch(ctx, nil)
	if err != nil || results == nil || len(results) != 0 {
		t.Fatalf("empty batch = %v, %v", results, err)
	}

	if nilClient.Endpoint() != "" || nilClient.Notifications() != nil || nilClient.Close() != nil || client.Notifications() != nil || client.Close() != nil {
		t.Fatal("nil or HTTP client lifecycle methods returned unexpected values")
	}
}

func TestResultDecodingFailures(t *testing.T) {
	var out string
	for _, result := range []BatchResult{
		{},
		{Result: json.RawMessage(`{`)},
		{Result: json.RawMessage(`42`)},
	} {
		if err := result.Decode(&out); err == nil {
			t.Fatalf("Decode(%s) succeeded", result.Result)
		}
	}
	result := BatchResult{Result: json.RawMessage(`"OK"`)}
	if err := result.Decode(nil); err == nil {
		t.Fatal("Decode accepted nil destination")
	}
	notification := Notification{Params: json.RawMessage(`{`)}
	if _, err := notification.DecodeEvent(); err == nil {
		t.Fatal("DecodeEvent accepted malformed JSON")
	}
	rpc := &RPCError{
		Code:    1,
		Message: "missing",
	}
	if got := rpc.Error(); got != "aria2 RPC error 1: missing" {
		t.Fatal(got)
	}
	for _, body := range []string{"", "unavailable"} {
		err := &HTTPError{
			Status: "503 Service Unavailable",
			Body:   body,
		}
		want := "aria2g: HTTP 503 Service Unavailable"
		if body != "" {
			want += ": " + body
		}

		if err.Error() != want {
			t.Fatalf("error = %q, want %q", err.Error(), want)
		}
	}
}

func TestConvenienceMethodsPreserveRPCFailures(t *testing.T) {
	client := contractClient(t, "getFiles", `["gid"]`, `[]`, true)
	_, err := client.GetURIs(context.Background(), "gid", 1)
	assertContractRPCError(t, err)
	client = contractClient(t, "tellStatus", `["gid",["bitfield","completedLength","totalLength"]]`, `{}`, true)
	_, err = client.GetPieceStat(context.Background(), "gid")
	assertContractRPCError(t, err)
	client = contractClient(t, "getVersion", `[]`, `42`, false)
	_, err = client.GetVersion(context.Background())
	var typeError *json.UnmarshalTypeError
	if !errors.As(err, &typeError) {
		t.Fatalf("error = %v, want result type mismatch", err)
	}
}
