package aria2g

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestGetURIsSelectsFileIndex(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}

		if req.Method != "aria2.getFiles" || len(req.Params) != 2 || req.Params[0] != "token:secret" || req.Params[1] != "gid" {
			t.Errorf("unexpected request: %+v", req)
		}
		_ = json.NewEncoder(w).Encode(response{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  json.RawMessage(`[{"index":"2","uris":[{"uri":"second","status":"waiting"}]},{"index":"1","uris":[{"uri":"first","status":"used"}]}]`),
		})
	}))
	defer server.Close()
	client, err := New(server.URL, "secret")
	if err != nil {
		t.Fatal(err)
	}
	for index, want := range map[int]string{
		1: "first",
		2: "second",
	} {
		uris, err := client.GetURIs(context.Background(), "gid", index)
		if err != nil || len(uris) != 1 || uris[0].URI != want {
			t.Fatalf("index %d: uris = %+v, error = %v", index, uris, err)
		}
	}
	if _, err := client.GetURIs(context.Background(), "gid", 999); err == nil {
		t.Fatal("missing index was accepted")
	}
	before := requests.Load()
	for _, index := range []int{0, -1} {
		if _, err := client.GetURIs(context.Background(), "gid", index); err == nil {
			t.Fatalf("invalid index %d was accepted", index)
		}
	}
	if requests.Load() != before {
		t.Fatal("invalid index made an RPC request")
	}
}
