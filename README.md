# aria2g

`aria2g` is a concurrent-safe Go client for aria2c's JSON-RPC API over HTTP and WebSocket.

```sh
go get github.com/depthbomb/aria2g
```

```go
client, err := aria2g.New("http://localhost:6800", "rpc-secret")
if err != nil {
	log.Fatal(err)
}

gid, err := client.AddURI(context.Background(), []string{
	"https://example.com/archive.zip",
}, aria2g.Options{
	"dir":                       "downloads",
	"max-connection-per-server": "8",
	"header":                    []string{"Accept-Language: en", "Cache-Control: no-cache"},
}, nil)
```

Start aria2 with RPC enabled:

```text
aria2c --enable-rpc --rpc-listen-port=6800 --rpc-secret=rpc-secret
```

Every operation accepts a `context.Context`, and clients may be shared by concurrent goroutines. Authentication tokens
are inserted automatically only where aria2 permits them, including inside batch and `system.multicall` calls.

## API coverage

The typed API covers every aria2 1.37.0 RPC method:

- URI, torrent, and Metalink submission
- graceful and forced pause, resume, removal, and shutdown
- active, waiting, stopped, and individual download status
- files, URIs, peers, HTTP/FTP servers, and piece completion
- queue positions and source URI changes
- per-download and global options, global statistics, session information, and result cleanup
- `system.multicall`, `system.listMethods`, and `system.listNotifications`

`Client.Call` remains available for extensions or newer daemon methods. aria2's numeric download fields remain strings,
avoiding overflow or precision loss. Pass nil or an empty slice to status methods to omit the optional key filter and
request every field.

`Options` accepts string values and the documented `[]string` form used by repeatable `header` and `index-out` options.

## Batching

`Batch` uses native JSON-RPC batching, preserves call order even if the server reorders responses, and reports failures
per call:

```go
results, err := client.Batch(ctx, []aria2g.MethodCall{
	{Method: "getVersion"},
	{Method: "getGlobalStat"},
})
if err != nil {
	log.Fatal(err)
}

var version aria2g.Version
if err := results[0].Decode(&version); err != nil {
	log.Fatal(err)
}
```

`MultiCall` is also available when compatibility with `system.multicall` is required.

## WebSocket notifications

WebSocket clients expose the same typed methods and native batching, plus aria2's six server notifications:

```go
client, err := aria2g.DialWebSocket(ctx, "http://localhost:6800", "rpc-secret")
if err != nil {
	log.Fatal(err)
}
defer client.Close()

for notification := range client.Notifications() {
	event, err := notification.DecodeEvent()
	if err != nil {
		continue
	}
	log.Printf("%s: %s", notification.Method, event.GID)
}
```

The endpoint scheme is converted automatically (`http` to `ws`, `https` to `wss`).
Notification buffering is bounded to 64 events by default. Applications should
continuously drain `Notifications`; if the buffer fills, the connection closes
with `ErrNotificationOverflow` instead of silently losing events or growing
memory without bound. Set `Config.NotificationBuffer` to tune the bound.

## Errors and limits

aria2 failures are returned as `*aria2g.RPCError`, including matching JSON-RPC error envelopes sent with HTTP 400.
Other non-success HTTP responses are `*aria2g.HTTPError`. Responses are
limited to 16 MiB by default; configure `MaxResponseBytes`, request `Timeout`, TLS settings, or a custom HTTP client with
`NewWithConfig` / `DialWebSocketWithConfig`. Individual calls can always be canceled through their context.

## Performance

`aria2g` is a thin JSON-RPC client. End-to-end RPC latency and download
throughput are normally dominated by aria2c, the network, and the requested
workload. Native `Batch` can reduce transport round trips when independent
calls can be grouped.

A pre-1.0 profiling pass found and removed reflection-heavy `MultiCall`
payloads, redundant native-batch response storage, a redundant WebSocket JSON
decode, and an extra authenticated-parameter copy. The following client-only
microbenchmark results compare the implementations before and after those
changes:

| Benchmark                                          |                           Before |                           After |                  Improvement |
|----------------------------------------------------|---------------------------------:|--------------------------------:|-----------------------------:|
| Authenticated request construction                 |        215.8 ns, 200 B, 6 allocs |       144.4 ns, 152 B, 4 allocs |  33% faster, 24% fewer bytes |
| `MultiCall` request build and marshal, 1,000 calls | 1.643 ms, 838 KiB, 17,010 allocs | 1.094 ms, 361 KiB, 8,006 allocs |  33% faster, 57% fewer bytes |
| Native batch response ordering, 1,000 calls        |                76.69 us, 176 KiB |              51.58 us, 68.1 KiB |  33% faster, 61% fewer bytes |
| WebSocket response routing                         |        2.041 us, 184 B, 4 allocs |       1.112 us, 168 B, 3 allocs | 45% faster, 25% fewer allocs |

These are medians from eight samples per revision on Go 1.27.0,
Windows/amd64, an Intel Core i7-9700K, and `GOMAXPROCS=8`. Benchstat reported
`p < 0.001` for each timing improvement. The benchmarks deliberately exclude
socket and daemon work, so the absolute values are revision-comparison data,
not a latency SLA. Loopback transport results were not published because they
measured the mock server and Windows networking more than the library and were
too variable to support a performance claim.

Run the maintained benchmarks locally with:

```powershell
$env:ARIA2G_SKIP_LIVE = '1'
go test -run '^$' -bench . -benchmem -benchtime=750ms -count=8 .
```

For meaningful comparisons, use the same machine, power state, and Go
toolchain for both revisions, then compare their raw output with `benchstat`.

## Examples

Runnable programs for client setup, downloads, batching, concurrency, and
WebSocket notifications are available in the [`examples`](examples) directory.

## Testing

When `aria2c` is installed, `go test ./...` automatically starts an isolated
loopback daemon with a temporary directory and exercises both HTTP and
WebSocket RPC paths. Set `ARIA2G_ENDPOINT` (and optionally `ARIA2G_SECRET`) to
run those compatibility tests against an existing daemon instead. If `aria2c`
is unavailable, the live tests are skipped and the in-process protocol tests
still run. Set `ARIA2G_SKIP_LIVE=1` to run only the in-process tests even when
`aria2c` is installed.
