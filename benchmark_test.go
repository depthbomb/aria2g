package aria2g

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

var (
	benchmarkDownload Download
	benchmarkResponse response
	benchmarkRequest  request
	benchmarkBytes    []byte
	benchmarkResults  []BatchResult
)

var benchmarkDownloadJSON = json.RawMessage(`{
	"gid":"0123456789abcdef",
	"status":"active",
	"totalLength":"104857600",
	"completedLength":"52428800",
	"downloadSpeed":"1234567",
	"uploadSpeed":"0",
	"connections":"8",
	"files":[{
		"index":"1",
		"path":"/downloads/example.bin",
		"length":"104857600",
		"completedLength":"52428800",
		"selected":"true",
		"uris":[{"uri":"https://example.invalid/file","status":"used"}]
	}]
}`)

func BenchmarkRequestResponseProtocol(b *testing.B) {
	for _, secret := range []string{"", "benchmark-secret"} {
		name := "without_secret"
		if secret != "" {
			name = "with_secret"
		}
		b.Run(name, func(b *testing.B) {
			client := &Client{secret: secret}
			params := []any{"0123456789abcdef", []string{"gid", "status", "files"}}
			b.ReportAllocs()
			for b.Loop() {
				req, err := client.makeRequest("aria2.tellStatus", params)
				if err != nil {
					b.Fatal(err)
				}
				encoded, err := json.Marshal(req)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkBytes = encoded
				var result Download
				rpc := response{JSONRPC: "2.0", ID: req.ID, Result: benchmarkDownloadJSON}
				if err := decodeResponse(req.ID, rpc, &result); err != nil {
					b.Fatal(err)
				}
				benchmarkDownload = result
			}
		})
	}
}

func BenchmarkMakeRequest(b *testing.B) {
	params := []any{"0123456789abcdef", []string{"gid", "status", "files"}}
	for _, secret := range []string{"", "benchmark-secret"} {
		name := "without_secret"
		if secret != "" {
			name = "with_secret"
		}
		b.Run(name, func(b *testing.B) {
			client := &Client{secret: secret}
			b.ReportAllocs()
			for b.Loop() {
				req, err := client.makeRequest("aria2.tellStatus", params)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkRequest = req
			}
		})
	}
}

func BenchmarkMultiCallRequestMarshal(b *testing.B) {
	for _, size := range []int{10, 1000} {
		b.Run(fmt.Sprintf("%d_calls", size), func(b *testing.B) {
			calls := make([]MethodCall, size)
			for i := range calls {
				calls[i] = MethodCall{Method: "tellStatus", Params: []any{"0123456789abcdef", []string{"gid", "status"}}}
			}
			client := &Client{secret: "benchmark-secret"}
			b.ReportAllocs()
			for b.Loop() {
				requests, err := client.makeMultiCallRequests(calls)
				if err != nil {
					b.Fatal(err)
				}
				data, err := json.Marshal(requests)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkBytes = data
			}
		})
	}
}

func BenchmarkBatchResponseOrdering(b *testing.B) {
	for _, size := range []int{10, 1000} {
		b.Run(fmt.Sprintf("%d_calls", size), func(b *testing.B) {
			requests := make([]request, size)
			responses := make([]response, size)
			for i := range requests {
				id := uint64(i + 1)
				requests[i] = request{ID: id}
				responses[size-1-i] = response{JSONRPC: "2.0", ID: id, Result: json.RawMessage(`"ok"`)}
			}
			b.ReportAllocs()
			for b.Loop() {
				results, err := orderBatchResults(requests, responses)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkResults = results
			}
		})
	}
}

func BenchmarkWebSocketRouteResponse(b *testing.B) {
	const responseID = uint64(42)
	data := []byte(`{"jsonrpc":"2.0","id":42,"result":{"version":"1.37.0","enabledFeatures":["BitTorrent","HTTPS"]}}`)
	responses := make(chan response, 1)
	transport := &wsTransport{
		pending: make(map[uint64]chan response, 1),
		closed:  make(chan struct{}),
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := transport.register(responseID, responses); err != nil {
			b.Fatal(err)
		}
		if err := transport.route(data); err != nil {
			b.Fatal(err)
		}
		benchmarkResponse = <-responses
	}
}

func BenchmarkReadLimited(b *testing.B) {
	for _, size := range []int{4 << 10, 1 << 20} {
		b.Run(byteSizeName(size), func(b *testing.B) {
			payload := bytes.Repeat([]byte("x"), size)
			reader := bytes.NewReader(payload)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				reader.Reset(payload)
				data, err := readLimited(reader, int64(size))
				if err != nil {
					b.Fatal(err)
				}
				benchmarkBytes = data
			}
		})
	}
}

func byteSizeName(size int) string {
	if size >= 1<<20 {
		return "1_MiB"
	}
	return "4_KiB"
}

func BenchmarkNotificationDecode(b *testing.B) {
	notification := Notification{
		Method: NotificationDownloadComplete,
		Params: json.RawMessage(`[{"gid":"0123456789abcdef"}]`),
	}
	b.ReportAllocs()
	for b.Loop() {
		event, err := notification.DecodeEvent()
		if err != nil {
			b.Fatal(err)
		}
		if event.GID == "" {
			b.Fatal("empty GID")
		}
	}
}

func BenchmarkHTTPResponseKnownLength(b *testing.B) {
	for _, size := range []int{4 << 10, 1 << 20} {
		b.Run(byteSizeName(size), func(b *testing.B) {
			payload := bytes.Repeat([]byte("x"), size)
			reader := bytes.NewReader(payload)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				reader.Reset(payload)
				data, err := readHTTPResponse(reader, DefaultMaxResponseBytes, int64(size))
				if err != nil {
					b.Fatal(err)
				}
				benchmarkBytes = data
			}
		})
	}
}
