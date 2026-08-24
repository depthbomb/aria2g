// Program batch combines independent JSON-RPC calls into one request.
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

	client, err := aria2g.New(*endpoint, *secret)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	results, err := client.Batch(ctx, []aria2g.MethodCall{
		{Method: "getVersion"},
		{Method: "getGlobalStat"},
		{Method: "tellActive", Params: []any{[]string{"gid", "status"}}},
	})
	if err != nil {
		log.Fatal(err)
	}

	var version aria2g.Version
	if err := results[0].Decode(&version); err != nil {
		log.Fatal(err)
	}
	var stats aria2g.GlobalStat
	if err := results[1].Decode(&stats); err != nil {
		log.Fatal(err)
	}
	var active []aria2g.Download
	if err := results[2].Decode(&active); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("aria2 %s: %s active, %s waiting; download speed %s B/s\n",
		version.Version, stats.NumActive, stats.NumWaiting, stats.DownloadSpeed)
	for _, download := range active {
		fmt.Printf("  %s: %s\n", download.GID, download.Status)
	}
}
