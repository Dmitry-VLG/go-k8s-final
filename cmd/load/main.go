// Command load runs a bounded, open-loop HTTP load test against the service.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"
)

type result struct {
	elapsed  time.Duration
	accepted bool
}

func main() {
	url := flag.String("url", "http://localhost:18081/ingest", "ingest URL")
	rate := flag.Int("rate", 500, "target requests per second")
	duration := flag.Duration("duration", 5*time.Minute, "generation duration")
	workers := flag.Int("workers", 64, "concurrent workers")
	flag.Parse()
	if *rate <= 0 || *rate > 100000 || *duration <= 0 || *workers <= 0 {
		panic("invalid rate, duration or workers")
	}
	const body = `{"timestamp":"2026-12-06T12:00:00Z","cpu":30,"rps":100}`
	jobs := make(chan struct{}, *workers*4)
	results := make(chan result, *workers*4)
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConns: *workers, MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers}}
	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				start := time.Now()
				resp, err := client.Post(*url, "application/json", bytes.NewBufferString(body))
				ok := false
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					ok = resp.StatusCode == http.StatusAccepted
				}
				results <- result{time.Since(start), ok}
			}
		}()
	}
	var latencies []time.Duration
	var accepted, failed int
	done := make(chan struct{})
	go func() {
		for r := range results {
			latencies = append(latencies, r.elapsed)
			if r.accepted {
				accepted++
			} else {
				failed++
			}
		}
		close(done)
	}()
	start := time.Now()
	ticker := time.NewTicker(time.Second / time.Duration(*rate))
	timer := time.NewTimer(*duration)
	dropped, scheduled := 0, 0
generate:
	for {
		select {
		case <-timer.C:
			break generate
		case <-ticker.C:
			scheduled++
			select {
			case jobs <- struct{}{}:
			default:
				dropped++
			}
		}
	}
	ticker.Stop()
	close(jobs)
	wg.Wait()
	close(results)
	<-done
	elapsed := time.Since(start)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	var p95 time.Duration
	if len(latencies) > 0 {
		p95 = latencies[(len(latencies)-1)*95/100]
	}
	fmt.Printf("target_rps=%d generation_duration=%s elapsed=%s workers=%d\n", *rate, *duration, elapsed.Round(time.Millisecond), *workers)
	fmt.Printf("ticker_events=%d submitted=%d generator_dropped=%d accepted_202=%d failed=%d\n", scheduled, scheduled-dropped, dropped, accepted, failed)
	fmt.Printf("accepted_rps_over_elapsed=%.2f p95_latency_ms=%.2f\n", float64(accepted)/elapsed.Seconds(), float64(p95)/float64(time.Millisecond))
	fmt.Println("202 means accepted into queue, not necessarily processed; compare ticker_events with target rate × duration.")
}
