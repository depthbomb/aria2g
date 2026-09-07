package aria2g

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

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
