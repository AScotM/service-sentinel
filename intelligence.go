package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
)

// A missing counter is not a measurement of zero.
func metric(raw string) (uint64, bool) {
	n, err := strconv.ParseUint(raw, 10, 64)
	return n, err == nil && n != ^uint64(0)
}
func known(fields map[string]bool, key string) bool { return fields == nil || fields[key] }
func displayMetric(u Unit, key string, n uint64) string {
	if !known(u.Available, key) {
		return "N/A"
	}
	return strconv.FormatUint(n, 10)
}
func displayMemory(u Unit) string {
	if !known(u.Available, "MemoryCurrent") {
		return "N/A"
	}
	if u.Memory == 0 {
		return "0 B"
	}
	return humanBytes(u.Memory)
}
func displayCPU(u Unit) string {
	if !u.CPUValid {
		return "N/A"
	}
	return fmt.Sprintf("%.2f", u.CPUPercent)
}
func managerCall(ctx context.Context, cfg Config, args ...string) (string, error) {
	if cfg.User {
		args = append([]string{"--user"}, args...)
	}
	return systemctl(ctx, cfg.Timeout, args...)
}

// Boot and manager identity prevent comparisons between unrelated counters.
func identity(host string, user bool) string {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil || strings.TrimSpace(string(boot)) == "" {
		return ""
	}
	scope := "system"
	if user {
		scope = fmt.Sprintf("user:%d", os.Getuid())
	}
	return host + ":" + strings.TrimSpace(string(boot)) + ":" + scope
}

type collectedUnit struct {
	unit Unit
	err  error
}

// Workers write to distinct result slots; output order remains deterministic.
func parallelCollect(ctx context.Context, cfg Config, names []string) []collectedUnit {
	results := make([]collectedUnit, len(names))
	jobs := make(chan int)
	var wg sync.WaitGroup
	workers := min(max(cfg.Workers, 1), len(names))
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if err := ctx.Err(); err != nil {
					results[i] = collectedUnit{Unit{Name: names[i], Status: "unknown", Available: map[string]bool{}}, err}
					continue
				}
				u, err := showUnit(ctx, cfg, names[i])
				results[i] = collectedUnit{u, err}
			}
		}()
	}
	for i := range names {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	return results
}

// Only report dependencies whose failed state was actually observed.
func correlate(units []Unit) {
	states := map[string]string{}
	for _, u := range units {
		states[u.Name] = u.ActiveState
	}
	for i := range units {
		u := &units[i]
		for _, dep := range u.Requires {
			if states[dep] == "failed" {
				if u.Status == "healthy" {
					u.Status = "warning"
				}
				u.Reasons = append(u.Reasons, "required service failed: "+dep)
			}
		}
	}
}
func dashboard(w io.Writer, s Snapshot) {
	fmt.Fprintln(w, "\n=== SERVICE SENTINEL / 2.0.0 ===")
	n := s.Summary.Total
	known := n - s.Summary.Unknown
	if n == 0 {
		fmt.Fprintln(w, "Coverage: N/A (no services)")
		return
	}
	fmt.Fprintf(w, "Coverage: %.1f%% (%d/%d)\n", 100*float64(known)/float64(n), known, n)
	if known > 0 {
		score := 100 * (float64(s.Summary.Healthy) + 0.5*float64(s.Summary.Warning)) / float64(known)
		fmt.Fprintf(w, "Health score: %.1f/100\n", score)
	}
	for _, u := range s.Units {
		for _, event := range u.Events {
			fmt.Fprintf(w, "EVENT %s: %s\n", u.Name, event)
		}
	}
}
