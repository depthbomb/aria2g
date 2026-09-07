package aria2g

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	if os.Getenv("ARIA2G_ENDPOINT") != "" || os.Getenv("ARIA2G_SKIP_LIVE") == "1" {
		os.Exit(m.Run())
	}
	aria2c, err := exec.LookPath("aria2c")
	if err != nil {
		os.Exit(m.Run())
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "aria2g: reserve integration port:", err)
		os.Exit(1)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	tempDir, err := os.MkdirTemp("", "aria2g-integration-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "aria2g: create integration directory:", err)
		os.Exit(1)
	}
	const secret = "aria2g-integration-secret"
	cmd := exec.Command(aria2c,
		"--no-conf=true",
		"--enable-rpc=true",
		"--rpc-listen-all=false",
		"--rpc-listen-port="+strconv.Itoa(port),
		"--rpc-secret="+secret,
		"--disable-ipv6=true",
		"--file-allocation=none",
		"--console-log-level=warn",
		"--stop-with-process="+strconv.Itoa(os.Getpid()),
		"--dir="+tempDir,
	)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(tempDir)
		fmt.Fprintln(os.Stderr, "aria2g: start aria2c integration daemon:", err)
		os.Exit(1)
	}
	exited := make(chan error, 1)
	go func() {
		exited <- cmd.Wait()
	}()
	endpoint := "http://127.0.0.1:" + strconv.Itoa(port) + "/jsonrpc"
	ready := false
	client, _ := NewWithConfig(Config{Endpoint: endpoint, Secret: secret, Timeout: 200 * time.Millisecond})
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if _, err := client.GetVersion(context.Background()); err == nil {
			ready = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		killIntegrationDaemon(cmd, exited)
		_ = os.RemoveAll(tempDir)
		fmt.Fprintln(os.Stderr, "aria2g: aria2c integration daemon did not become ready")
		os.Exit(1)
	}
	_ = os.Setenv("ARIA2G_ENDPOINT", endpoint)
	_ = os.Setenv("ARIA2G_SECRET", secret)
	code := m.Run()
	stopIntegrationDaemon(client, cmd, exited)
	_ = os.RemoveAll(tempDir)
	os.Exit(code)
}

func stopIntegrationDaemon(client *Client, cmd *exec.Cmd, exited <-chan error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = client.ForceShutdown(ctx)
	cancel()
	if waitForIntegrationDaemon(exited, 5*time.Second) {
		return
	}
	killIntegrationDaemon(cmd, exited)
}

func killIntegrationDaemon(cmd *exec.Cmd, exited <-chan error) {
	_ = cmd.Process.Kill()
	if !waitForIntegrationDaemon(exited, 5*time.Second) {
		fmt.Fprintln(os.Stderr, "aria2g: timed out waiting for integration daemon to stop")
	}
}

func waitForIntegrationDaemon(exited <-chan error, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-exited:
		return true
	case <-timer.C:
		return false
	}
}

// Set ARIA2G_ENDPOINT to use an existing aria2 RPC server instead of the
// automatically provisioned system aria2c.
func TestLiveGetVersion(t *testing.T) {
	endpoint := os.Getenv("ARIA2G_ENDPOINT")
	if endpoint == "" {
		t.Skip("ARIA2G_ENDPOINT is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := New(endpoint, os.Getenv("ARIA2G_SECRET"))
	if err != nil {
		t.Fatal(err)
	}
	v, err := c.GetVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if v.Version == "" {
		t.Fatal("aria2 returned no version")
	}
}

func TestLiveHTTPRPCError(t *testing.T) {
	endpoint := os.Getenv("ARIA2G_ENDPOINT")
	if endpoint == "" {
		t.Skip("ARIA2G_ENDPOINT is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := New(endpoint, os.Getenv("ARIA2G_SECRET"))
	if err != nil {
		t.Fatal(err)
	}
	var result string
	err = client.Call(ctx, "noSuchMethod", &result)
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != 1 {
		t.Fatalf("error = %v, want RPCError code 1", err)
	}
}

func TestLiveRPCSurface(t *testing.T) {
	endpoint := os.Getenv("ARIA2G_ENDPOINT")
	if endpoint == "" {
		t.Skip("ARIA2G_ENDPOINT is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client, err := New(endpoint, os.Getenv("ARIA2G_SECRET"))
	if err != nil {
		t.Fatal(err)
	}

	methods, err := client.ListMethods(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantMethods := []string{
		"aria2.addUri", "aria2.addTorrent", "aria2.addMetalink",
		"aria2.remove", "aria2.forceRemove", "aria2.pause", "aria2.pauseAll",
		"aria2.forcePause", "aria2.forcePauseAll", "aria2.unpause", "aria2.unpauseAll",
		"aria2.tellStatus", "aria2.getUris", "aria2.getFiles", "aria2.getPeers",
		"aria2.getServers", "aria2.tellActive", "aria2.tellWaiting", "aria2.tellStopped",
		"aria2.changePosition", "aria2.changeUri", "aria2.getOption", "aria2.changeOption",
		"aria2.getGlobalOption", "aria2.changeGlobalOption", "aria2.getGlobalStat",
		"aria2.purgeDownloadResult", "aria2.removeDownloadResult", "aria2.getVersion",
		"aria2.getSessionInfo", "aria2.shutdown", "aria2.forceShutdown", "aria2.saveSession",
		"system.multicall", "system.listMethods", "system.listNotifications",
	}
	for _, method := range wantMethods {
		if !slices.Contains(methods, method) {
			t.Errorf("daemon does not advertise %s", method)
		}
	}
	if slices.Contains(methods, "aria2.getPieceStat") {
		t.Error("unexpected getPieceStat RPC method; convenience method should use tellStatus")
	}

	if _, err := client.ListNotifications(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.TellActive(ctx, nil); err != nil {
		t.Fatalf("TellActive with omitted keys: %v", err)
	}
	if _, err := client.TellWaiting(ctx, 0, 10, nil); err != nil {
		t.Fatalf("TellWaiting with omitted keys: %v", err)
	}
	if _, err := client.TellStopped(ctx, 0, 10, nil); err != nil {
		t.Fatalf("TellStopped with omitted keys: %v", err)
	}
	if _, err := client.GetGlobalOption(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetGlobalStat(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetSessionInfo(ctx); err != nil {
		t.Fatal(err)
	}

	batch, err := client.Batch(ctx, []MethodCall{{Method: "getVersion"}, {Method: "system.listMethods"}})
	if err != nil {
		t.Fatal(err)
	}
	var version Version
	if err := batch[0].Decode(&version); err != nil || version.Version == "" {
		t.Fatalf("batch version=%#v err=%v", version, err)
	}
	var batchMethods []string
	if err := batch[1].Decode(&batchMethods); err != nil || len(batchMethods) == 0 {
		t.Fatalf("batch methods=%#v err=%v", batchMethods, err)
	}

	multicall, err := client.MultiCall(ctx, []MethodCall{{Method: "getVersion"}, {Method: "system.listMethods"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(multicall) != 2 {
		t.Fatalf("multicall returned %d slots", len(multicall))
	}
}

func TestLiveWebSocketDownloadLifecycle(t *testing.T) {
	endpoint := os.Getenv("ARIA2G_ENDPOINT")
	if endpoint == "" {
		t.Skip("ARIA2G_ENDPOINT is not set")
	}
	if !endpointIsLoopback(endpoint) {
		t.Skip("download lifecycle test requires an aria2c daemon on the local host")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := DialWebSocket(ctx, endpoint, os.Getenv("ARIA2G_SECRET"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	payload := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(1<<20))
		chunk := make([]byte, 1024)
		for written := 0; written < 1<<20; written += len(chunk) {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
		}
	}))
	defer payload.Close()

	if _, err := client.GetVersion(ctx); err != nil {
		t.Fatal(err)
	}
	batch, err := client.Batch(ctx, []MethodCall{{Method: "getVersion"}, {Method: "getGlobalStat"}})
	if err != nil || len(batch) != 2 {
		t.Fatalf("WebSocket batch len=%d err=%v", len(batch), err)
	}

	out := "aria2g-integration-" + time.Now().Format("20060102150405.000000000") + ".bin"
	gid, err := client.AddURI(ctx, []string{payload.URL + "/payload.bin"}, Options{
		"dir":                t.TempDir(),
		"out":                out,
		"max-download-limit": "1K",
		"allow-overwrite":    "true",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, _ = client.ForceRemove(cleanup, gid)
		_, _ = client.RemoveDownloadResult(cleanup, gid)
	}()

	waitNotification(t, ctx, client.Notifications(), "aria2.onDownloadStart", gid)
	status, err := client.TellStatus(ctx, gid, nil)
	if err != nil || status.GID != gid {
		t.Fatalf("status=%#v err=%v", status, err)
	}
	uris, err := client.GetURIs(ctx, gid, 1)
	if err != nil || len(uris) != 1 || uris[0].URI != payload.URL+"/payload.bin" {
		t.Fatalf("file URIs=%#v err=%v", uris, err)
	}

	if _, err := client.GetURIs(ctx, gid, 2); err == nil {
		t.Fatal("GetURIs accepted a nonexistent file index")
	}
	piece, err := client.GetPieceStat(ctx, gid)
	if err != nil || piece.TotalLength == "" {
		t.Fatalf("piece=%#v err=%v", piece, err)
	}
	if _, err := client.Pause(ctx, gid); err != nil {
		t.Fatal(err)
	}
	waitNotification(t, ctx, client.Notifications(), "aria2.onDownloadPause", gid)
	if _, err := client.Unpause(ctx, gid); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ForceRemove(ctx, gid); err != nil {
		t.Fatal(err)
	}
	waitNotification(t, ctx, client.Notifications(), "aria2.onDownloadStop", gid)
}

func endpointIsLoopback(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil {
		return false
	}
	host := u.Hostname()
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func waitNotification(t *testing.T, ctx context.Context, notifications <-chan Notification, method, gid string) {
	t.Helper()
	for {
		select {
		case notification, ok := <-notifications:
			if !ok {
				t.Fatal("notification channel closed")
			}
			if notification.Method != method {
				continue
			}
			event, err := notification.DecodeEvent()
			if err != nil {
				t.Fatal(err)
			}
			if event.GID == gid {
				return
			}
		case <-ctx.Done():
			encoded, _ := json.Marshal(method)
			t.Fatalf("timed out waiting for %s: %v", encoded, ctx.Err())
		}
	}
}
