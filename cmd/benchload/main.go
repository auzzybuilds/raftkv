// Command benchload measures throughput and latency against a running raftkv
// cluster. It discovers the leader through /status and sends requests directly
// to it.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type statusResp struct {
	ID     string `json:"id"`
	Role   string `json:"role"`
	Leader string `json:"leader_id"`
}

func main() {
	var (
		addrs     = flag.String("addr", "http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083", "comma-separated node URLs")
		mode      = flag.String("mode", "put", "workload: put, get, or mixed")
		workers   = flag.Int("workers", 16, "concurrent workers")
		ops       = flag.Int("ops", 1000, "total operations")
		valueSize = flag.Int("value-size", 64, "value size in bytes for puts")
	)
	flag.Parse()
	if *workers < 1 || *ops < 1 {
		fmt.Fprintln(os.Stderr, "benchload: --workers and --ops must be positive")
		os.Exit(2)
	}

	client := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *workers * 2,
			MaxIdleConnsPerHost: *workers * 2,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	leader, leaderID, err := findLeader(client, splitAddrs(*addrs))
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchload:", err)
		os.Exit(1)
	}
	value := strings.Repeat("x", *valueSize)
	fmt.Printf("leader: %s (id=%s)\n", leader, leaderID)
	fmt.Printf("mode=%s workers=%d ops=%d value_bytes=%d\n", *mode, *workers, *ops, *valueSize)

	var (
		wg        sync.WaitGroup
		nextOp    atomic.Int64
		errorsCnt atomic.Int64
		mu        sync.Mutex
		all       []time.Duration
	)
	start := time.Now()
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			local := make([]time.Duration, 0, *ops / *workers + 1)
			localIdx := 0
			for {
				n := int(nextOp.Add(1) - 1)
				if n >= *ops {
					break
				}
				keyIdx := localIdx
				doPut := true
				switch *mode {
				case "put":
					doPut = true
				case "get":
					// Reads target keys written by this worker in a prior put
					// run with the same --workers value.
					doPut = false
				case "mixed":
					// Alternate PUT/GET on the same key so every read hits.
					doPut = localIdx%2 == 0
					keyIdx = localIdx / 2
				default:
					errorsCnt.Add(1)
					continue
				}
				key := fmt.Sprintf("bench:%d:%d", worker, keyIdx%64)
				localIdx++
				t0 := time.Now()
				var req *http.Request
				var rerr error
				if doPut {
					req, rerr = http.NewRequest(http.MethodPut, leader+"/kv/"+key, bytes.NewReader([]byte(value)))
				} else {
					req, rerr = http.NewRequest(http.MethodGet, leader+"/kv/"+key, nil)
				}
				if rerr != nil {
					errorsCnt.Add(1)
					continue
				}
				resp, derr := client.Do(req)
				if derr != nil {
					errorsCnt.Add(1)
				} else {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					if resp.StatusCode >= 400 {
						errorsCnt.Add(1)
					}
				}
				local = append(local, time.Since(t0))
			}
			mu.Lock()
			all = append(all, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	perc := func(p float64) time.Duration {
		if len(all) == 0 {
			return 0
		}
		idx := int(float64(len(all)-1) * p)
		return all[idx]
	}
	completed := len(all)
	fmt.Printf("completed=%d errors=%d elapsed=%s\n", completed, errorsCnt.Load(), elapsed.Round(time.Millisecond))
	if elapsed > 0 {
		fmt.Printf("throughput=%.1f ops/s\n", float64(completed)/elapsed.Seconds())
	}
	fmt.Printf("latency p50=%s p95=%s p99=%s max=%s\n",
		perc(0.50).Round(time.Microsecond),
		perc(0.95).Round(time.Microsecond),
		perc(0.99).Round(time.Microsecond),
		perc(1.0).Round(time.Microsecond),
	)
	if errorsCnt.Load() > 0 {
		os.Exit(1)
	}
}

func splitAddrs(s string) []string {
	var out []string
	for _, a := range strings.Split(s, ",") {
		a = strings.TrimSpace(a)
		if a != "" {
			out = append(out, strings.TrimRight(a, "/"))
		}
	}
	return out
}

func findLeader(client *http.Client, addrs []string) (string, string, error) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, addr := range addrs {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr+"/status", nil)
			if err != nil {
				cancel()
				continue
			}
			resp, err := client.Do(req)
			cancel()
			if err != nil {
				continue
			}
			var st statusResp
			decodeErr := json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
			if decodeErr == nil && st.Role == "leader" {
				return addr, st.ID, nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return "", "", fmt.Errorf("no leader found among %v", addrs)
}
