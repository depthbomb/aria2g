// Program add-download submits a URI and follows it until it stops.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/depthbomb/aria2g"
)

func main() {
	endpoint := flag.String("endpoint", "http://localhost:6800", "aria2 JSON-RPC endpoint")
	secret := flag.String("secret", "rpc-secret", "aria2 RPC secret")
	uri := flag.String("url", "", "URI to download (required)")
	dir := flag.String("dir", "downloads", "download directory as seen by aria2c")
	flag.Parse()
	if *uri == "" {
		log.Fatal("-url is required")
	}

	client, err := aria2g.NewWithConfig(aria2g.Config{
		Endpoint: *endpoint,
		Secret:   *secret,
		Timeout:  10 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	gid, err := client.AddURI(ctx, []string{*uri}, aria2g.Options{
		"dir":                       *dir,
		"max-connection-per-server": "4",
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("created download %s\n", gid)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		status, err := client.TellStatus(ctx, gid, []string{
			"status", "completedLength", "totalLength", "downloadSpeed", "errorMessage",
		})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("status=%-8s bytes=%s/%s speed=%s B/s\n",
			status.Status, status.CompletedLength, status.TotalLength, status.DownloadSpeed)

		switch status.Status {
		case "complete":
			return
		case "error", "removed":
			log.Fatalf("download %s: %s: %s", gid, status.Status, status.ErrorMessage)
		}

		select {
		case <-ctx.Done():
			log.Printf("stopped monitoring %s: %v", gid, ctx.Err())
			return
		case <-ticker.C:
		}
	}
}
