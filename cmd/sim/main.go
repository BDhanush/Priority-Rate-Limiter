// Command sim runs a load simulation of the priority rate limiter.
//
// It spins up several producer goroutines that flood the scheduler with
// alerts across priority levels 1..100, a single dispatcher that admits
// alerts to a (simulated) expensive downstream under a token-bucket budget,
// and a reporter that prints live and final statistics.
//
// Real ingest is 500M-1T alerts/day (~6M-12M/sec), way more than one box can
// generate, so the sim just preserves the ratio that matters - ingest >>
// egress - and compresses time via -speed so an hour of budget elapses in
// seconds.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"priority-ratelimiter/internal/ratelimit"
	"priority-ratelimiter/internal/scheduler"
)

func main() {
	var (
		duration    = flag.Duration("duration", 12*time.Second, "wall-clock length of the simulation")
		egressPerHr = flag.Float64("egress", 5000, "downstream budget in alerts/hour (the real target)")
		speed       = flag.Float64("speed", 3600, "time-compression factor (3600 => 1 sim-hour per real second)")
		burst       = flag.Float64("burst", 50, "token-bucket capacity (max downstream burst)")
		producers   = flag.Int("producers", 6, "number of concurrent producer goroutines")
		ingestRate  = flag.Int("ingest", 40000, "alerts/sec generated PER producer")
		capPerLevel = flag.Int("cap", 2000, "bounded queue capacity per level")
		dist        = flag.String("dist", "uniform", "level distribution: uniform | skew-high | skew-low")
		seed        = flag.Int64("seed", 1, "PRNG seed")
	)
	flag.Parse()

	effEgressPerSec := (*egressPerHr / 3600.0) * *speed
	rl := ratelimit.PerHour(*egressPerHr**speed, *burst)
	s := scheduler.New(*capPerLevel, rl)

	fmt.Println("┌─────────────────────────────────────────────────────────────┐")
	fmt.Println("│         Priority-Aware Rate Limiter — Load Simulation        │")
	fmt.Println("└─────────────────────────────────────────────────────────────┘")
	fmt.Printf("  downstream budget : %.0f alerts/hour  (real target)\n", *egressPerHr)
	fmt.Printf("  time compression  : x%.0f  (=> effective %.0f admits/sec)\n", *speed, effEgressPerSec)
	fmt.Printf("  offered load      : %d producers x %d/sec = %s alerts/sec\n",
		*producers, *ingestRate, commafmt(uint64(*producers**ingestRate)))
	fmt.Printf("  overload ratio    : ~%.0fx more offered than admitted\n",
		float64(*producers**ingestRate)/effEgressPerSec)
	fmt.Printf("  per-level capacity: %d   distribution: %s   duration: %s\n\n",
		*capPerLevel, *dist, *duration)

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() { <-sig; cancel() }() // Ctrl-C ends the run early

	// Dispatcher: the single consumer that respects the global budget.
	var lastAdmit atomic.Int64
	go s.Run(ctx, func(a scheduler.Alert) {
		lastAdmit.Store(int64(a.Level))
		// A real system would call the LLM here; the simulation just accounts it.
	})

	// Producers: flood the scheduler with prioritized alerts.
	var wg sync.WaitGroup
	var idGen atomic.Uint64
	for p := 0; p < *producers; p++ {
		wg.Add(1)
		go func(pseed int64) {
			defer wg.Done()
			runProducer(ctx, s, &idGen, *ingestRate, *dist, pseed)
		}(*seed + int64(p))
	}

	// Live reporter.
	reporterDone := make(chan struct{})
	go func() {
		defer close(reporterDone)
		start := time.Now()
		tick := time.NewTicker(1 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				st := s.Snapshot()
				elapsed := time.Since(start).Seconds()
				fmt.Printf("  [t=%4.0fs] offered=%s  admitted=%s (%.1f/s)  dropped=%s  queued=%s  top-level=%d\n",
					elapsed,
					commafmt(st.TotSubmitted), commafmt(st.TotDispatched),
					float64(st.TotDispatched)/elapsed,
					commafmt(st.TotDropped), commafmt(st.TotDepth),
					lastAdmit.Load())
			}
		}
	}()

	wg.Wait() // producers stop when ctx expires
	<-ctx.Done()
	<-reporterDone
	time.Sleep(30 * time.Millisecond) // let the dispatcher observe cancellation

	report(s.Snapshot(), *duration, effEgressPerSec)
}

// runProducer generates alerts at approximately ratePerSec, using small
// batched sleeps since a per-alert sleep would be dominated by timer overhead.
func runProducer(ctx context.Context, s *scheduler.Scheduler, idGen *atomic.Uint64,
	ratePerSec int, dist string, seed int64) {

	rng := rand.New(rand.NewSource(seed))
	const batch = 200
	interval := time.Duration(float64(time.Second) * float64(batch) / float64(ratePerSec))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for i := 0; i < batch; i++ {
				s.Submit(scheduler.Alert{
					ID:    idGen.Add(1),
					Level: uint8(sampleLevel(rng, dist)),
					Born:  time.Now(),
				})
			}
		}
	}
}

// sampleLevel draws a priority 1..100 under the chosen distribution.
func sampleLevel(rng *rand.Rand, dist string) int {
	var v int
	switch dist {
	case "skew-high": // most alerts are high priority (heavy contention at top)
		v = int(float64(scheduler.MaxLevel) * (1 - rng.Float64()*rng.Float64()))
	case "skew-low": // most alerts are low priority (dramatic starvation of the tail)
		v = int(float64(scheduler.MaxLevel) * rng.Float64() * rng.Float64())
	default: // uniform
		return 1 + rng.Intn(scheduler.MaxLevel)
	}
	if v < 1 {
		return 1
	}
	if v > scheduler.MaxLevel {
		return scheduler.MaxLevel
	}
	return v
}

// report prints the final breakdown: only the highest levels get served, and
// the amount admitted tracks the configured budget.
func report(st scheduler.Stats, dur time.Duration, effEgressPerSec float64) {
	fmt.Println("\n╔══════════════════════════════════════════════════════════════╗")
	fmt.Println("║                        FINAL REPORT                          ║")
	fmt.Println("╚══════════════════════════════════════════════════════════════╝")
	fmt.Printf("  offered   : %14s alerts\n", commafmt(st.TotSubmitted))
	fmt.Printf("  admitted  : %14s alerts  (%.2f%% of offered)\n",
		commafmt(st.TotDispatched), pct(st.TotDispatched, st.TotSubmitted))
	fmt.Printf("  dropped   : %14s alerts  (%.2f%% shed under backpressure)\n",
		commafmt(st.TotDropped), pct(st.TotDropped, st.TotSubmitted))
	fmt.Printf("  queued    : %14s alerts  (still buffered at shutdown)\n", commafmt(st.TotDepth))
	fmt.Printf("  admit rate: %14.2f /sec   (budget was %.2f/sec)\n\n",
		float64(st.TotDispatched)/dur.Seconds(), effEgressPerSec)

	// Which levels actually got served, highest first, plus starvation and
	// active-level counts, all in one pass over the range.
	var served []scheduler.LevelStat
	lowest, highest, active, starved := 0, 0, 0, 0
	for lvl := scheduler.MaxLevel; lvl >= 1; lvl-- {
		ls := st.Levels[lvl]
		if ls.Submitted == 0 {
			continue
		}
		active++
		if ls.Dispatched > 0 {
			served = append(served, ls)
			if highest == 0 {
				highest = lvl
			}
			lowest = lvl
		} else {
			starved++
		}
	}

	fmt.Printf("  Priority worked: admitted alerts span levels %d..%d.\n", lowest, highest)
	fmt.Println("  Top served levels (highest priority first):")
	fmt.Println("   level │   offered │  admitted │   dropped │ served%")
	fmt.Println("  ───────┼───────────┼───────────┼───────────┼────────")
	shown := served
	if len(shown) > 12 {
		shown = shown[:12]
	}
	for _, ls := range shown {
		fmt.Printf("   %5d │ %9s │ %9s │ %9s │ %6.1f%%\n",
			ls.Level, commafmt(ls.Submitted), commafmt(ls.Dispatched),
			commafmt(ls.Dropped), pct(ls.Dispatched, ls.Submitted))
	}

	fmt.Printf("\n  Starvation: %d of %d active levels received alerts but got 0 admissions.\n",
		starved, active)
	fmt.Println("  This is the expected consequence of STRICT priority under overload.")
	fmt.Println("  See README for mitigations (aging, reserved per-tier quota, WFQ/DRR).")
}

func pct(a, b uint64) float64 {
	if b == 0 {
		return 0
	}
	return 100 * float64(a) / float64(b)
}

// commafmt formats an unsigned int with thousands separators, e.g. 1,234,567.
func commafmt(n uint64) string {
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var parts []string
	if rem := len(s) % 3; rem > 0 {
		parts = append(parts, s[:rem])
		s = s[rem:]
	}
	for len(s) > 0 {
		parts = append(parts, s[:3])
		s = s[3:]
	}
	out := parts[0]
	for _, p := range parts[1:] {
		out += "," + p
	}
	return out
}
