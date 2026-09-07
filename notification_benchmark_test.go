package aria2g

import "testing"

func BenchmarkNotificationDelivery(b *testing.B) {
	transport := &wsTransport{
		closed:        make(chan struct{}),
		notifications: make(chan Notification, 64),
	}
	defer close(transport.closed)
	data := []byte(`{"jsonrpc":"2.0","method":"aria2.onDownloadComplete","params":[{"gid":"0123456789abcdef"}]}`)
	b.ReportAllocs()
	for b.Loop() {
		if err := transport.route(data); err != nil {
			b.Fatal(err)
		}
		<-transport.notifications
	}
}
