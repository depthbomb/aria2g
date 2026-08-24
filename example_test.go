package aria2g_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/depthbomb/aria2g"
)

func ExampleNew() {
	client, err := aria2g.New("", "")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(client.Endpoint())
	// Output: http://localhost:6800/jsonrpc
}

func ExampleNewWithConfig() {
	client, err := aria2g.NewWithConfig(aria2g.Config{
		Endpoint:         "https://downloads.example.com/aria2",
		Secret:           "rpc-secret",
		Timeout:          30 * time.Second,
		MaxResponseBytes: 4 << 20,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(client.Endpoint())
	// Output: https://downloads.example.com/aria2/jsonrpc
}

func ExampleClient_AddURI() {
	client, err := aria2g.New("http://localhost:6800", "rpc-secret")
	if err != nil {
		log.Fatal(err)
	}

	gid, err := client.AddURI(context.Background(), []string{
		"https://example.com/archive.zip",
	}, aria2g.Options{
		"dir":                       "downloads",
		"max-connection-per-server": "8",
	}, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(gid)
}

func ExampleClient_Call() {
	client, err := aria2g.New("http://localhost:6800", "rpc-secret")
	if err != nil {
		log.Fatal(err)
	}

	// Call provides access to RPC methods that do not yet have a typed wrapper.
	var methods []string
	if err := client.Call(context.Background(), "system.listMethods", &methods); err != nil {
		log.Fatal(err)
	}
	fmt.Println(methods)
}

func ExampleClient_Batch() {
	client, err := aria2g.New("http://localhost:6800", "rpc-secret")
	if err != nil {
		log.Fatal(err)
	}

	results, err := client.Batch(context.Background(), []aria2g.MethodCall{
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
	fmt.Println(version.Version)
}

func ExampleDialWebSocket() {
	ctx := context.Background()
	client, err := aria2g.DialWebSocket(ctx, "http://localhost:6800", "rpc-secret")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	for notification := range client.Notifications() {
		event, err := notification.DecodeEvent()
		if err != nil {
			log.Printf("invalid notification: %v", err)
			continue
		}
		fmt.Printf("%s: %s\n", notification.Method, event.GID)
	}
}

func ExampleNotification_DecodeEvent() {
	n := aria2g.Notification{
		Method: aria2g.NotificationDownloadComplete,
		Params: json.RawMessage(`[{"gid":"2089b05ecca3d829"}]`),
	}
	event, err := n.DecodeEvent()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(event.GID)
	// Output: 2089b05ecca3d829
}
