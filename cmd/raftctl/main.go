package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/csneha9902/raftlab/pkg/client"
)

func parseNodes(raw string) ([]string, map[string]string, error) {
	var ids []string
	addrs := make(map[string]string)
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, nil, fmt.Errorf("invalid node spec %q (want id=host:port)", item)
		}
		ids = append(ids, parts[0])
		addrs[parts[0]] = parts[1]
	}
	if len(ids) == 0 {
		return nil, nil, fmt.Errorf("no nodes specified")
	}
	return ids, addrs, nil
}

func main() {
	var (
		nodesRaw = flag.String("nodes", "n1=127.0.0.1:9101,n2=127.0.0.1:9102,n3=127.0.0.1:9103", "comma-separated id=kvHost:port")
		op       = flag.String("op", "get", "operation: get, put, append, bench, status")
		key      = flag.String("key", "k1", "key")
		value    = flag.String("value", "", "value for put/append")
		clients  = flag.Int("clients", 8, "concurrent clients for bench")
		ops      = flag.Int("ops", 500, "total operations for bench")
		timeout  = flag.Duration("timeout", 5*time.Second, "request timeout")
	)
	flag.Parse()

	ids, addrs, err := parseNodes(*nodesRaw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	ep := client.NewNetEndpoint(addrs)
	defer func() { _ = ep.Close() }()

	switch *op {
	case "get":
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		c := client.NewClerk(ids, ep)
		val, found, err := c.Get(ctx, *key)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("value=%q found=%v\n", val, found)

	case "put":
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		c := client.NewClerk(ids, ep)
		if err := c.Put(ctx, *key, *value); err != nil {
			fmt.Fprintf(os.Stderr, "put error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("ok")

	case "append":
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		c := client.NewClerk(ids, ep)
		if err := c.Append(ctx, *key, *value); err != nil {
			fmt.Fprintf(os.Stderr, "append error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("ok")

	case "bench":
		runBench(ids, ep, *clients, *ops, *timeout)

	case "status":
		statuses := make([]any, 0, len(ids))
		for _, id := range ids {
			ctx, cancel := context.WithTimeout(context.Background(), *timeout)
			st, err := ep.Status(ctx, id)
			cancel()
			if err != nil {
				statuses = append(statuses, map[string]any{"id": id, "error": err.Error()})
			} else {
				statuses = append(statuses, st)
			}
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(statuses)

	default:
		fmt.Fprintf(os.Stderr, "unknown op %q\n", *op)
		os.Exit(1)
	}
}

func runBench(ids []string, ep *client.NetEndpoint, numClients, totalOps int, timeout time.Duration) {
	perClient := totalOps / numClients
	if perClient < 1 {
		perClient = 1
	}
	actualOps := perClient * numClients

	var (
		wg     sync.WaitGroup
		latMu  sync.Mutex
		latMS  = make([]float64, 0, actualOps)
		errCnt atomic.Int64
	)

	start := time.Now()
	for cid := 0; cid < numClients; cid++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			clerk := client.NewClerk(ids, ep)
			localLat := make([]float64, 0, perClient)
			for i := 0; i < perClient; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				t0 := time.Now()
				var err error
				k := fmt.Sprintf("bench-k-%d", i%16)
				switch i % 3 {
				case 0:
					err = clerk.Put(ctx, k, fmt.Sprintf("v-%d-%d", id, i))
				case 1:
					err = clerk.Append(ctx, k, "+")
				case 2:
					_, _, err = clerk.Get(ctx, k)
				}
				dt := float64(time.Since(t0).Microseconds()) / 1000.0
				cancel()
				if err != nil {
					errCnt.Add(1)
				} else {
					localLat = append(localLat, dt)
				}
			}
			latMu.Lock()
			latMS = append(latMS, localLat...)
			latMu.Unlock()
		}(cid)
	}
	wg.Wait()
	elapsed := time.Since(start)

	sort.Float64s(latMS)
	p50 := 0.0
	p95 := 0.0
	if len(latMS) > 0 {
		p50 = latMS[len(latMS)/2]
		p95 = latMS[(len(latMS)*95)/100]
	}
	throughput := float64(len(latMS)) / elapsed.Seconds()

	out := map[string]any{
		"ops_completed":  len(latMS),
		"errors":         errCnt.Load(),
		"elapsed_ms":     float64(elapsed.Microseconds()) / 1000.0,
		"throughput_ops": throughput,
		"p50_ms":         p50,
		"p95_ms":         p95,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}
