// Program websocket prints aria2 download events until interrupted.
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
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	client, err := aria2g.DialWebSocketWithConfig(dialCtx, aria2g.Config{
		Endpoint:           *endpoint,
		Secret:             *secret,
		NotificationBuffer: 128,
	})
	cancel()
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	version, err := client.GetVersion(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("connected to aria2 %s; waiting for events (Ctrl+C to stop)\n", version.Version)

	for {
		select {
		case <-ctx.Done():
			return
		case notification, ok := <-client.Notifications():
			if !ok {
				if ctx.Err() == nil {
					log.Print("WebSocket notification stream closed")
				}
				return
			}
			event, err := notification.DecodeEvent()
			if err != nil {
				log.Printf("discarding malformed %s notification: %v", notification.Method, err)
				continue
			}
			fmt.Printf("%s: %s\n", notification.Method, event.GID)
		}
	}
}
