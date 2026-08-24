# Examples

These programs expect an aria2c daemon with JSON-RPC enabled. For local use:

```console
aria2c --enable-rpc --rpc-listen-port=6800 --rpc-secret=rpc-secret
```

Each example accepts `-endpoint` and `-secret` flags. Their defaults match the
command above.

| Example                                  | Demonstrates                                                        |
|------------------------------------------|---------------------------------------------------------------------|
| [`version`](version)                     | Creating an HTTP client and reading daemon information              |
| [`add-download`](add-download)           | Adding a URI with options and polling its status                    |
| [`batch`](batch)                         | Sending several independent calls in one JSON-RPC request           |
| [`concurrent-status`](concurrent-status) | Sharing a client safely between goroutines                          |
| [`websocket`](websocket)                 | Calling methods and consuming download notifications over WebSocket |

Run an example from the module root, for example:

```console
go run ./examples/version
go run ./examples/add-download -url https://example.com/archive.zip -dir ./downloads
go run ./examples/concurrent-status 0123456789abcdef fedcba9876543210
go run ./examples/websocket
```

The add-download example creates a real aria2 download. The WebSocket example
only observes notifications; create, pause, or complete a download in another
terminal to see events.
