package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/clm-platform/clm/internal/models"
)

var skus = []string{
	"SKU-MILK-1L",
	"SKU-RICE-5KG",
	"SKU-EGGS-12",
	"SKU-CHICKEN-1KG",
	"SKU-WATER-1500ML",
	"SKU-COFFEE-200G",
}

type summary struct {
	TargetRPS     int     `json:"target_rps"`
	DurationSec   float64 `json:"duration_sec"`
	AchievedRPS   float64 `json:"achieved_rps"`
	TotalSent     int64   `json:"total_sent"`
	Status2xx     int64   `json:"status_2xx"`
	Status4xx     int64   `json:"status_4xx"`
	Status5xx     int64   `json:"status_5xx"`
	TransportErrs int64   `json:"transport_errors"`
	ErrorRatePct  float64 `json:"error_rate_pct"`
	LatencyP50Ms  float64 `json:"latency_p50_ms"`
	LatencyP95Ms  float64 `json:"latency_p95_ms"`
	LatencyP99Ms  float64 `json:"latency_p99_ms"`
	LatencyMaxMs  float64 `json:"latency_max_ms"`
	LatencyAvgMs  float64 `json:"latency_avg_ms"`
	Tag           string  `json:"tag"`
}

func main() {
	target := flag.String("target", "http://127.0.0.1:8081/api/v1/orders", "Order API endpoint URL")
	rate := flag.Int("rate", 100, "Target requests per second (e.g. 100, 500, 1000)")
	duration := flag.Duration("duration", 15*time.Second, "Test duration")
	workers := flag.Int("workers", 0, "Max concurrent workers (0 = auto)")
	timeout := flag.Duration("timeout", 8*time.Second, "Per-request HTTP timeout")
	tag := flag.String("tag", "", "Correlation ID prefix for tracking generated logs in PostgreSQL")
	jsonOut := flag.Bool("json", false, "Emit machine-readable JSON summary")
	flag.Parse()

	if *rate <= 0 {
		fmt.Fprintln(os.Stderr, "rate must be > 0")
		os.Exit(1)
	}
	if *tag == "" {
		*tag = fmt.Sprintf("load-%drps-%d", *rate, time.Now().Unix())
	}
	maxWorkers := *workers
	if maxWorkers <= 0 {
		maxWorkers = max(*rate/2, 64)
		if maxWorkers > 600 {
			maxWorkers = 600
		}
	}

	transport := &http.Transport{
		MaxIdleConns:        maxWorkers * 2,
		MaxIdleConnsPerHost: maxWorkers * 2,
		MaxConnsPerHost:     maxWorkers * 2,
		IdleConnTimeout:     60 * time.Second,
	}
	client := &http.Client{
		Timeout:   *timeout,
		Transport: transport,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	// Pre-marshal a small pool of realistic order payloads to minimize load-gen CPU overhead.
	payloads := make([][]byte, len(skus))
	for i, sku := range skus {
		b, _ := json.Marshal(models.CreateOrderRequest{
			CustomerID:  fmt.Sprintf("cust-dd-%d", i+1),
			Items:       []models.OrderItem{{SKU: sku, Quantity: (i % 3) + 1}},
			AmountCents: int64(1500 + i*1200),
			Currency:    "IDR",
		})
		payloads[i] = b
	}

	var (
		totalSent     atomic.Int64
		status2xx     atomic.Int64
		status4xx     atomic.Int64
		status5xx     atomic.Int64
		transportErrs atomic.Int64
		latMu         sync.Mutex
		latencies     = make([]time.Duration, 0, int(duration.Seconds())*(*rate))
	)

	// Token channel paced at target RPS using batched 10ms ticks for smooth high-rate pacing.
	jobs := make(chan int64, maxWorkers*2)
	var wg sync.WaitGroup
	for range maxWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localLat := make([]time.Duration, 0, 256)
			for seq := range jobs {
				body := payloads[int(seq)%len(payloads)]
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, *target, bytes.NewReader(body))
				if err != nil {
					transportErrs.Add(1)
					continue
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Correlation-ID", fmt.Sprintf("%s-%d", *tag, seq))

				reqStart := time.Now()
				resp, err := client.Do(req)
				elapsed := time.Since(reqStart)
				localLat = append(localLat, elapsed)

				if err != nil {
					transportErrs.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				switch {
				case resp.StatusCode >= 200 && resp.StatusCode < 300:
					status2xx.Add(1)
				case resp.StatusCode >= 400 && resp.StatusCode < 500:
					status4xx.Add(1)
				default:
					status5xx.Add(1)
				}
			}
			latMu.Lock()
			latencies = append(latencies, localLat...)
			latMu.Unlock()
		}()
	}

	start := time.Now()
	const ticksPerSec = 100 // 10ms pacing granularity
	ticker := time.NewTicker(time.Second / ticksPerSec)
	defer ticker.Stop()

	var seq int64
	var deficit float64
	perTick := float64(*rate) / float64(ticksPerSec)

loop:
	for {
		select {
		case <-runCtx.Done():
			break loop
		case <-ticker.C:
			deficit += perTick
			toSend := int(deficit)
			deficit -= float64(toSend)
			for range toSend {
				seq++
				// Randomize SKU distribution slightly while keeping non-blocking backpressure tracking.
				idx := seq + int64(rand.IntN(len(payloads)))
				select {
				case jobs <- idx:
					totalSent.Add(1)
				case <-runCtx.Done():
					break loop
				default:
					// Worker pool saturated; count as dropped/client-side backpressure? Wait briefly via blocking send
					// unless runCtx ends so achieved RPS accurately reflects server throughput limit.
					select {
					case jobs <- idx:
						totalSent.Add(1)
					case <-runCtx.Done():
						break loop
					}
				}
			}
		}
	}

	close(jobs)
	wg.Wait()
	elapsedTotal := time.Since(start)

	slices.Sort(latencies)
	sent := totalSent.Load()
	s2 := status2xx.Load()
	s4 := status4xx.Load()
	s5 := status5xx.Load()
	tErr := transportErrs.Load()

	var errRate float64
	if sent > 0 {
		errRate = float64(s5+tErr) / float64(sent) * 100.0
	}

	res := summary{
		TargetRPS:     *rate,
		DurationSec:   elapsedTotal.Seconds(),
		AchievedRPS:   float64(sent) / elapsedTotal.Seconds(),
		TotalSent:     sent,
		Status2xx:     s2,
		Status4xx:     s4,
		Status5xx:     s5,
		TransportErrs: tErr,
		ErrorRatePct:  errRate,
		LatencyP50Ms:  percentileMs(latencies, 0.50),
		LatencyP95Ms:  percentileMs(latencies, 0.95),
		LatencyP99Ms:  percentileMs(latencies, 0.99),
		LatencyMaxMs:  percentileMs(latencies, 1.00),
		LatencyAvgMs:  avgMs(latencies),
		Tag:           *tag,
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
		return
	}

	fmt.Printf("Load Test Summary (tag=%s)\n", res.Tag)
	fmt.Printf("  Target RPS     : %d req/s\n", res.TargetRPS)
	fmt.Printf("  Achieved RPS   : %.1f req/s (%.2fs)\n", res.AchievedRPS, res.DurationSec)
	fmt.Printf("  Total Requests : %d (2xx=%d, 4xx=%d, 5xx=%d, transport_err=%d)\n",
		res.TotalSent, res.Status2xx, res.Status4xx, res.Status5xx, res.TransportErrs)
	fmt.Printf("  5xx+Net Error  : %.2f%%\n", res.ErrorRatePct)
	fmt.Printf("  Latency (ms)   : avg=%.2f  p50=%.2f  p95=%.2f  p99=%.2f  max=%.2f\n",
		res.LatencyAvgMs, res.LatencyP50Ms, res.LatencyP95Ms, res.LatencyP99Ms, res.LatencyMaxMs)
}

func percentileMs(sorted []time.Duration, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * q)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return float64(sorted[idx].Microseconds()) / 1000.0
}

func avgMs(sorted []time.Duration) float64 {
	if len(sorted) == 0 {
		return 0
	}
	var total time.Duration
	for _, d := range sorted {
		total += d
	}
	return float64(total.Microseconds()) / float64(len(sorted)) / 1000.0
}
