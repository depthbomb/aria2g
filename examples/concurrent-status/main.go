// Program concurrent-status fetches several download statuses concurrently.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/depthbomb/aria2g"
)

type result struct {
	gid    string
	status aria2g.Download
	err    error
}

func main() {
	endpoint := flag.String("endpoint", "http://localhost:6800", "aria2 JSON-RPC endpoint")
	secret := flag.String("secret", "rpc-secret", "aria2 RPC secret")
	flag.Parse()
	if flag.NArg() == 0 {
		log.Fatal("provide one or more download GIDs")
	}

	client, err := aria2g.New(*endpoint, *secret)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	results := make(chan result, flag.NArg())
	var wg sync.WaitGroup
	for _, gid := range flag.Args() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, err := client.TellStatus(ctx, gid, []string{
				"gid", "status", "completedLength", "totalLength",
			})
			results <- result{gid: gid, status: status, err: err}
		}()
	}
	go func() {
		wg.Wait()
		close(results)
	}()

	failed := false
	for result := range results {
		if result.err != nil {
			log.Printf("status request for %s failed: %v", result.gid, result.err)
			failed = true
			continue
		}
		fmt.Printf("%s: %-8s %s/%s bytes\n", result.status.GID, result.status.Status,
			result.status.CompletedLength, result.status.TotalLength)
	}
	if failed {
		log.Fatal("one or more status requests failed")
	}
}
