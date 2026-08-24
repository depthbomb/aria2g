// Program version prints information about the aria2c daemon.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/depthbomb/aria2g"
)

func main() {
	endpoint := flag.String("endpoint", "http://localhost:6800", "aria2 JSON-RPC endpoint")
	secret := flag.String("secret", "rpc-secret", "aria2 RPC secret")
	flag.Parse()

	client, err := aria2g.NewWithConfig(aria2g.Config{
		Endpoint: *endpoint,
		Secret:   *secret,
		Timeout:  5 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	version, err := client.GetVersion(ctx)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("aria2 %s\n", version.Version)
	fmt.Println("Features:")
	for _, feature := range version.EnabledFeatures {
		fmt.Printf("  %s\n", feature)
	}
}
