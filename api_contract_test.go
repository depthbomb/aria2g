package aria2g

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func contractClient(t *testing.T, method, params, result string, fail bool) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		var want []any
		if err := json.Unmarshal([]byte(params), &want); err != nil {
			t.Error(err)
			return
		}
		want = append([]any{"token:secret"}, want...)
		if req.JSONRPC != "2.0" || req.Method != "aria2."+method || !reflect.DeepEqual(req.Params, want) {
			t.Errorf("request = %+v, want method %s params %+v", req, method, want)
		}
		rpc := response{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  json.RawMessage(result),
		}
		if fail {
			rpc.Result = nil
			rpc.Error = &RPCError{
				Code:    1,
				Message: "download unavailable",
			}
		}

		if err := json.NewEncoder(w).Encode(rpc); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	client, err := New(server.URL, "secret")
	if err != nil {
		t.Fatal(err)
	}

	return client
}

func assertContractRPCError(t *testing.T, err error) {
	t.Helper()
	var rpc *RPCError
	if !errors.As(err, &rpc) || rpc.Code != 1 || rpc.Message != "download unavailable" {
		t.Fatalf("error = %v, want original RPC error", err)
	}
}

func TestTypedMethodContracts(t *testing.T) {
	ctx := context.Background()
	position := 3
	options := Options{"max-download-limit": "1M"}
	tests := []struct {
		name   string
		method string
		params string
		result string
		invoke func(*Client) (any, error)
	}{
		{
			name:   "remove",
			method: "remove",
			params: `["gid"]`,
			result: `"gid"`,
			invoke: func(c *Client) (any, error) {
				return c.Remove(ctx, "gid")
			},
		},
		{
			name:   "force pause",
			method: "forcePause",
			params: `["gid"]`,
			result: `"gid"`,
			invoke: func(c *Client) (any, error) {
				return c.ForcePause(ctx, "gid")
			},
		},
		{
			name:   "position",
			method: "changePosition",
			params: `["gid",3,"POS_SET"]`,
			result: `3`,
			invoke: func(c *Client) (any, error) {
				return c.ChangePosition(ctx, "gid", 3, PositionSet)
			},
		},
		{
			name:   "options",
			method: "getOption",
			params: `["gid"]`,
			result: `{"max-download-limit":"1M"}`,
			invoke: func(c *Client) (any, error) {
				return c.GetOption(ctx, "gid")
			},
		},
		{
			name:   "peers",
			method: "getPeers",
			params: `["gid"]`,
			result: `[{"peerId":"peer","ip":"127.0.0.1","port":"6881","bitfield":"ff","amChoking":"false","peerChoking":"true","downloadSpeed":"42","uploadSpeed":"0","seeder":"true"}]`,
			invoke: func(c *Client) (any, error) {
				return c.GetPeers(ctx, "gid")
			},
		},
		{
			name:   "servers",
			method: "getServers",
			params: `["gid"]`,
			result: `[{"index":"1","servers":[{"uri":"https://example.com/file","currentUri":"https://example.com/file","downloadSpeed":"42"}]}]`,
			invoke: func(c *Client) (any, error) {
				return c.GetServers(ctx, "gid")
			},
		},
		{
			name:   "empty URIs",
			method: "addUri",
			params: `[[]]`,
			result: `"gid"`,
			invoke: func(c *Client) (any, error) {
				return c.AddURI(ctx, nil, nil, nil)
			},
		},
		{
			name:   "torrent position",
			method: "addTorrent",
			params: `["torrent",[],{},3]`,
			result: `"gid"`,
			invoke: func(c *Client) (any, error) {
				return c.AddTorrent(ctx, "torrent", nil, nil, &position)
			},
		},
		{
			name:   "torrent options",
			method: "addTorrent",
			params: `["torrent",["https://example.com/file"],{"max-download-limit":"1M"}]`,
			result: `"gid"`,
			invoke: func(c *Client) (any, error) {
				return c.AddTorrent(ctx, "torrent", []string{"https://example.com/file"}, options, nil)
			},
		},
		{
			name:   "metalink",
			method: "addMetalink",
			params: `["metalink"]`,
			result: `["one","two"]`,
			invoke: func(c *Client) (any, error) {
				return c.AddMetalink(ctx, "metalink", nil, nil)
			},
		},
		{
			name:   "metalink position",
			method: "addMetalink",
			params: `["metalink",{},3]`,
			result: `["one","two"]`,
			invoke: func(c *Client) (any, error) {
				return c.AddMetalink(ctx, "metalink", nil, &position)
			},
		},
		{
			name:   "metalink options",
			method: "addMetalink",
			params: `["metalink",{"max-download-limit":"1M"}]`,
			result: `["one"]`,
			invoke: func(c *Client) (any, error) {
				return c.AddMetalink(ctx, "metalink", options, nil)
			},
		},
		{
			name:   "waiting keys",
			method: "tellWaiting",
			params: `[-1,5,["gid"]]`,
			result: `[]`,
			invoke: func(c *Client) (any, error) {
				return c.TellWaiting(ctx, -1, 5, []string{"gid"})
			},
		},
		{
			name:   "stopped keys",
			method: "tellStopped",
			params: `[0,5,["gid"]]`,
			result: `[]`,
			invoke: func(c *Client) (any, error) {
				return c.TellStopped(ctx, 0, 5, []string{"gid"})
			},
		},
		{
			name:   "change URI position",
			method: "changeUri",
			params: `["gid",2,[],[],3]`,
			result: `[0,0]`,
			invoke: func(c *Client) (any, error) {
				return c.ChangeURI(ctx, "gid", 2, nil, nil, &position)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, fail := range []bool{false, true} {
				client := contractClient(t, tt.method, tt.params, tt.result, fail)
				got, err := tt.invoke(client)
				if fail {
					assertContractRPCError(t, err)
					continue
				}

				if err != nil {
					t.Fatal(err)
				}
				encoded, err := json.Marshal(got)
				if err != nil {
					t.Fatal(err)
				}
				var actual, expected any
				if err := json.Unmarshal(encoded, &actual); err != nil {
					t.Fatal(err)
				}

				if err := json.Unmarshal([]byte(tt.result), &expected); err != nil {
					t.Fatal(err)
				}

				if !reflect.DeepEqual(actual, expected) {
					t.Fatalf("result = %s, want %s", encoded, tt.result)
				}
			}
		})
	}
}

func TestCommandMethodContracts(t *testing.T) {
	ctx := context.Background()
	options := Options{"max-download-limit": "1M"}
	tests := []struct {
		method string
		params string
		invoke func(*Client) error
	}{
		{
			method: "pauseAll",
			params: `[]`,
			invoke: func(c *Client) error {
				return c.PauseAll(ctx)
			},
		},
		{
			method: "forcePauseAll",
			params: `[]`,
			invoke: func(c *Client) error {
				return c.ForcePauseAll(ctx)
			},
		},
		{
			method: "unpauseAll",
			params: `[]`,
			invoke: func(c *Client) error {
				return c.UnpauseAll(ctx)
			},
		},
		{
			method: "purgeDownloadResult",
			params: `[]`,
			invoke: func(c *Client) error {
				return c.PurgeDownloadResult(ctx)
			},
		},
		{
			method: "shutdown",
			params: `[]`,
			invoke: func(c *Client) error {
				return c.Shutdown(ctx)
			},
		},
		{
			method: "forceShutdown",
			params: `[]`,
			invoke: func(c *Client) error {
				return c.ForceShutdown(ctx)
			},
		},
		{
			method: "saveSession",
			params: `[]`,
			invoke: func(c *Client) error {
				return c.SaveSession(ctx)
			},
		},
		{
			method: "changeOption",
			params: `["gid",{"max-download-limit":"1M"}]`,
			invoke: func(c *Client) error {
				return c.ChangeOption(ctx, "gid", options)
			},
		},
		{
			method: "changeGlobalOption",
			params: `[{"max-download-limit":"1M"}]`,
			invoke: func(c *Client) error {
				return c.ChangeGlobalOption(ctx, options)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.method, func(t *testing.T) {
			for _, fail := range []bool{false, true} {
				client := contractClient(t, tt.method, tt.params, `"OK"`, fail)
				err := tt.invoke(client)
				if fail {
					assertContractRPCError(t, err)
				} else if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
