package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
)

type Config struct {
	Interval        time.Duration
	Count           int
	Timeout         time.Duration
	Format          string
	Units           []string
	All             bool
	FailedOnly      bool
	ChangesOnly     bool
	StateFile       string
	SaveState       bool
	MaxRestarts     uint64
	MaxMemory       uint64
	MaxCPU          float64
	IncludeInactive bool
	Output          string
}

type Unit struct {
	Name          string   `json:"name"`
	Description   string   `json:"description,omitempty"`
	LoadState     string   `json:"load_state"`
	ActiveState   string   `json:"active_state"`
	SubState      string   `json:"sub_state"`
	UnitFileState string   `json:"unit_file_state,omitempty"`
	Result        string   `json:"result,omitempty"`
	PID           uint64   `json:"pid"`
	Tasks         uint64   `json:"tasks"`
	Memory        uint64   `json:"memory_bytes"`
	CPUUsageNS    uint64   `json:"cpu_usage_nanoseconds"`
	CPUPercent    float64  `json:"cpu_percent"`
	Restarts      uint64   `json:"restarts"`
	ActiveSince   string   `json:"active_since,omitempty"`
	UptimeSeconds float64  `json:"uptime_seconds"`
	Status        string   `json:"status"`
	Reasons       []string `json:"reasons,omitempty"`
	Changed       bool     `json:"changed"`
	PreviousState string   `json:"previous_state,omitempty"`
}

type Snapshot struct {
	Timestamp       string   `json:"timestamp"`
	Host            string   `json:"host"`
	DurationSeconds float64  `json:"duration_seconds"`
	Summary         Summary  `json:"summary"`
	Units           []Unit   `json:"units"`
	Errors          []string `json:"errors,omitempty"`
	AllUnits        []Unit   `json:"-"`
}

type Summary struct {
	Total    int `json:"total"`
	Healthy  int `json:"healthy"`
	Warning  int `json:"warning"`
	Critical int `json:"critical"`
	Changed  int `json:"changed"`
}

type SavedUnit struct {
	ActiveState string `json:"active_state"`
	SubState    string `json:"sub_state"`
	Result      string `json:"result"`
	Restarts    uint64 `json:"restarts"`
	CPUUsageNS  uint64 `json:"cpu_usage_nanoseconds"`
}

type SavedState struct {
	Version   int                  `json:"version"`
	Timestamp string               `json:"timestamp"`
	Units     map[string]SavedUnit `json:"units"`
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("service-sentinel", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cfg Config
	var unitList string
	var maxMemoryMiB uint64
	fs.DurationVar(&cfg.Interval, "interval", 0, "sampling interval, e.g. 5s")
	fs.IntVar(&cfg.Count, "count", 0, "number of samples; zero means unlimited when interval is set")
	fs.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "timeout for each systemctl invocation")
	fs.StringVar(&cfg.Format, "format", "table", "table, json, jsonl, csv")
	fs.StringVar(&unitList, "units", "", "comma-separated service names or glob patterns")
	fs.BoolVar(&cfg.All, "all", false, "include all discovered services, including inactive")
	fs.BoolVar(&cfg.FailedOnly, "failed-only", false, "display warning and critical services only")
	fs.BoolVar(&cfg.ChangesOnly, "changes-only", false, "display only changed services")
	fs.StringVar(&cfg.StateFile, "state-file", "", "path to persistent comparison state")
	fs.BoolVar(&cfg.SaveState, "save-state", true, "save comparison state when state-file is set")
	fs.Uint64Var(&cfg.MaxRestarts, "max-restarts", 3, "warning threshold for service restart count, zero disables")
	fs.Uint64Var(&maxMemoryMiB, "max-memory-mib", 0, "warning threshold for service memory in MiB, zero disables")
	fs.Float64Var(&cfg.MaxCPU, "max-cpu", 0, "warning threshold for service CPU percentage, zero disables")
	fs.BoolVar(&cfg.IncludeInactive, "inactive-critical", false, "treat inactive services as critical")
	fs.StringVar(&cfg.Output, "output", "", "write report to file instead of stdout")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if cfg.Interval < 0 || cfg.Count < 0 || cfg.Timeout <= 0 || cfg.MaxCPU < 0 {
		fmt.Fprintln(stderr, "invalid interval, count, timeout or CPU threshold")
		return 2
	}
	if maxMemoryMiB > ^uint64(0)/(1024*1024) {
		fmt.Fprintln(stderr, "memory threshold too large")
		return 2
	}
	cfg.MaxMemory = maxMemoryMiB * 1024 * 1024
	cfg.Format = strings.ToLower(cfg.Format)
	switch cfg.Format {
	case "table", "json", "jsonl", "csv":
	default:
		fmt.Fprintln(stderr, "invalid format")
		return 2
	}
	if cfg.Format == "json" && cfg.Interval > 0 && cfg.Count != 1 {
		fmt.Fprintln(stderr, "use jsonl for repeated sampling")
		return 2
	}
	for _, unit := range strings.Split(unitList, ",") {
		if s := strings.TrimSpace(unit); s != "" {
			cfg.Units = append(cfg.Units, s)
		}
	}
	cfg.Units = append(cfg.Units, fs.Args()...)
	var output io.Writer = stdout
	if cfg.Output != "" {
		f, err := os.OpenFile(cfg.Output, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		defer f.Close()
		output = f
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	prior, err := loadState(cfg.StateFile)
	if err != nil {
		fmt.Fprintln(stderr, "state warning:", err)
	}
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "unknown"
	}
	var csvWriter *csv.Writer
	if cfg.Format == "csv" {
		csvWriter = csv.NewWriter(output)
		if err := csvWriter.Write([]string{"timestamp", "host", "unit", "description", "load", "active", "sub", "result", "pid", "tasks", "memory_bytes", "cpu_percent", "restarts", "uptime_seconds", "status", "changed", "previous_state", "reasons"}); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	samples := 0
	for {
		started := time.Now()
		snap := collect(ctx, cfg, hostname, prior, started)
		if err := render(output, csvWriter, cfg.Format, snap); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if cfg.SaveState && cfg.StateFile != "" {
			if err := storeState(cfg.StateFile, stateFromSnapshot(snap)); err != nil {
				fmt.Fprintln(stderr, "state warning:", err)
			}
		}
		prior = stateFromSnapshot(snap)
		samples++
		if cfg.Interval == 0 || (cfg.Count > 0 && samples >= cfg.Count) {
			break
		}
		delay := cfg.Interval - time.Since(started)
		if delay < 0 {
			delay = 0
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return 0
		case <-timer.C:
		}
	}
	if csvWriter != nil {
		csvWriter.Flush()
		if err := csvWriter.Error(); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	return 0
}

func systemctl(ctx context.Context, timeout time.Duration, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, "systemctl", args...)
	cmd.Env = append(os.Environ(), "SYSTEMD_COLORS=0", "SYSTEMD_PAGER=cat", "LC_ALL=C")
	data, err := cmd.CombinedOutput()
	if cctx.Err() != nil {
		return "", cctx.Err()
	}
	if err != nil {
		return "", fmt.Errorf("systemctl %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(data)))
	}
	return string(data), nil
}

func discover(ctx context.Context, cfg Config) ([]string, error) {
	if len(cfg.Units) > 0 {
		names := make(map[string]bool)
		needsDiscovery := false
		for _, s := range cfg.Units {
			if strings.ContainsAny(s, "*?[") {
				needsDiscovery = true
			} else {
				names[normalizeUnit(s)] = true
			}
		}
		if !needsDiscovery {
			return sortedKeys(names), nil
		}
		all, err := listUnits(ctx, cfg)
		if err != nil {
			return nil, err
		}
		for _, pattern := range cfg.Units {
			pattern = normalizeUnit(pattern)
			for _, name := range all {
				if matched, _ := filepath.Match(pattern, name); matched {
					names[name] = true
				}
			}
		}
		return sortedKeys(names), nil
	}
	return listUnits(ctx, cfg)
}

func normalizeUnit(s string) string {
	s = strings.TrimSpace(s)
	if !strings.Contains(s, ".") && !strings.ContainsAny(s, "*?[") {
		return s + ".service"
	}
	return s
}

func listUnits(ctx context.Context, cfg Config) ([]string, error) {
	args := []string{"list-units", "--type=service", "--all", "--no-legend", "--no-pager", "--plain"}
	output, err := systemctl(ctx, cfg.Timeout, args...)
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 0 {
			continue
		}
		name := fields[0]
		if name == "●" && len(fields) > 1 {
			name = fields[1]
		}
		if strings.HasSuffix(name, ".service") {
			names[name] = true
		}
	}
	return sortedKeys(names), nil
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func parseProperties(s string) map[string]string {
	result := map[string]string{}
	for _, line := range strings.Split(s, "\n") {
		key, value, ok := strings.Cut(line, "=")
		if ok {
			result[strings.TrimSpace(key)] = strings.TrimSpace(value)
		}
	}
	return result
}

func uintProperty(m map[string]string, k string) uint64 {
	v := m[k]
	if v == "" || v == "[not set]" || v == "infinity" {
		return 0
	}
	n, _ := strconv.ParseUint(v, 10, 64)
	return n
}

func showUnit(ctx context.Context, cfg Config, name string) (Unit, error) {
	properties := []string{"Id", "Description", "LoadState", "ActiveState", "SubState", "UnitFileState", "Result", "MainPID", "TasksCurrent", "MemoryCurrent", "CPUUsageNSec", "NRestarts", "ActiveEnterTimestampUSec"}
	args := []string{"show", name, "--no-pager"}
	for _, p := range properties {
		args = append(args, "-p", p)
	}
	output, err := systemctl(ctx, cfg.Timeout, args...)
	if err != nil {
		return Unit{Name: name, Status: "critical", Reasons: []string{err.Error()}}, err
	}
	m := parseProperties(output)
	unit := Unit{Name: name, Description: m["Description"], LoadState: m["LoadState"], ActiveState: m["ActiveState"], SubState: m["SubState"], UnitFileState: m["UnitFileState"], Result: m["Result"], PID: uintProperty(m, "MainPID"), Tasks: uintProperty(m, "TasksCurrent"), Memory: uintProperty(m, "MemoryCurrent"), CPUUsageNS: uintProperty(m, "CPUUsageNSec"), Restarts: uintProperty(m, "NRestarts")}
	if n := uintProperty(m, "ActiveEnterTimestampUSec"); n > 0 {
		since := time.UnixMicro(int64(n))
		unit.ActiveSince = since.Format(time.RFC3339)
		unit.UptimeSeconds = max(0, time.Since(since).Seconds())
	}
	return unit, nil
}

func evaluate(u *Unit, cfg Config, old SavedUnit, hasOld bool, elapsed float64) {
	u.Status = "healthy"
	if hasOld {
		u.PreviousState = old.ActiveState + "/" + old.SubState
		u.Changed = u.ActiveState != old.ActiveState || u.SubState != old.SubState || u.Result != old.Result || u.Restarts != old.Restarts
		if elapsed > 0 && u.CPUUsageNS >= old.CPUUsageNS {
			u.CPUPercent = 100 * float64(u.CPUUsageNS-old.CPUUsageNS) / (elapsed * 1e9)
		}
	}
	critical := func(reason string) { u.Status = "critical"; u.Reasons = append(u.Reasons, reason) }
	warning := func(reason string) {
		if u.Status != "critical" {
			u.Status = "warning"
		}
		u.Reasons = append(u.Reasons, reason)
	}
	if u.LoadState == "not-found" || u.LoadState == "error" || u.LoadState == "masked" {
		critical("unit unavailable: " + u.LoadState)
	}
	if u.ActiveState == "failed" {
		critical("failed service")
	}
	if u.ActiveState == "inactive" && cfg.IncludeInactive {
		critical("inactive service")
	}
	if u.ActiveState == "activating" || u.ActiveState == "deactivating" {
		warning("transitional state")
	}
	if u.Result != "" && u.Result != "success" && u.ActiveState != "inactive" {
		warning("service result: " + u.Result)
	}
	if cfg.MaxRestarts > 0 && u.Restarts >= cfg.MaxRestarts {
		warning(fmt.Sprintf("restarts %d >= %d", u.Restarts, cfg.MaxRestarts))
	}
	if cfg.MaxMemory > 0 && u.Memory >= cfg.MaxMemory {
		warning(fmt.Sprintf("memory %d >= %d", u.Memory, cfg.MaxMemory))
	}
	if cfg.MaxCPU > 0 && hasOld && u.CPUPercent >= cfg.MaxCPU {
		warning(fmt.Sprintf("CPU %.2f%% >= %.2f%%", u.CPUPercent, cfg.MaxCPU))
	}
	if hasOld && u.Restarts > old.Restarts {
		warning(fmt.Sprintf("restarted %d time(s) since last sample", u.Restarts-old.Restarts))
	}
}

func collect(ctx context.Context, cfg Config, host string, prior SavedState, started time.Time) Snapshot {
	snap := Snapshot{Timestamp: started.Format(time.RFC3339Nano), Host: host, Units: []Unit{}}
	names, err := discover(ctx, cfg)
	if err != nil {
		snap.Errors = append(snap.Errors, err.Error())
		return snap
	}
	previousTime, err := time.Parse(time.RFC3339Nano, prior.Timestamp)
	elapsed := 0.0
	if err == nil {
		elapsed = started.Sub(previousTime).Seconds()
	}
	if elapsed < 0 {
		elapsed = 0
	}
	snap.DurationSeconds = elapsed
	for _, name := range names {
		if ctx.Err() != nil {
			snap.Errors = append(snap.Errors, ctx.Err().Error())
			break
		}
		unit, showErr := showUnit(ctx, cfg, name)
		if showErr != nil {
			snap.Errors = append(snap.Errors, fmt.Sprintf("%s: %v", name, showErr))
		}
		old, found := prior.Units[name]
		if showErr == nil {
			evaluate(&unit, cfg, old, found, elapsed)
		}
		snap.AllUnits = append(snap.AllUnits, unit)
		if !cfg.All && len(cfg.Units) == 0 && unit.ActiveState == "inactive" && unit.Status == "healthy" {
			continue
		}
		snap.Summary.Total++
		switch unit.Status {
		case "healthy":
			snap.Summary.Healthy++
		case "warning":
			snap.Summary.Warning++
		case "critical":
			snap.Summary.Critical++
		}
		if unit.Changed {
			snap.Summary.Changed++
		}
		if cfg.FailedOnly && unit.Status == "healthy" {
			continue
		}
		if cfg.ChangesOnly && !unit.Changed {
			continue
		}
		snap.Units = append(snap.Units, unit)
	}
	return snap
}

func stateFromSnapshot(s Snapshot) SavedState {
	state := SavedState{Version: 1, Timestamp: s.Timestamp, Units: map[string]SavedUnit{}}
	units := s.AllUnits
	if units == nil {
		units = s.Units
	}
	for _, u := range units {
		state.Units[u.Name] = SavedUnit{ActiveState: u.ActiveState, SubState: u.SubState, Result: u.Result, Restarts: u.Restarts, CPUUsageNS: u.CPUUsageNS}
	}
	return state
}

func loadState(path string) (SavedState, error) {
	empty := SavedState{Version: 1, Units: map[string]SavedUnit{}}
	if path == "" {
		return empty, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return empty, nil
	}
	if err != nil {
		return empty, err
	}
	var state SavedState
	if err = json.Unmarshal(data, &state); err != nil {
		return empty, err
	}
	if state.Version != 1 {
		return empty, fmt.Errorf("unsupported state version %d", state.Version)
	}
	if state.Units == nil {
		state.Units = map[string]SavedUnit{}
	}
	return state, nil
}

func storeState(path string, state SavedState) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".service-sentinel-*")
	if err != nil {
		return err
	}
	temp := f.Name()
	defer os.Remove(temp)
	if err = f.Chmod(0600); err != nil {
		f.Close()
		return err
	}
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(temp, path)
}

func render(w io.Writer, cw *csv.Writer, format string, s Snapshot) error {
	switch format {
	case "json", "jsonl":
		enc := json.NewEncoder(w)
		if format == "json" {
			enc.SetIndent("", "  ")
		}
		return enc.Encode(s)
	case "csv":
		for _, u := range s.Units {
			row := []string{s.Timestamp, s.Host, u.Name, u.Description, u.LoadState, u.ActiveState, u.SubState, u.Result, strconv.FormatUint(u.PID, 10), strconv.FormatUint(u.Tasks, 10), strconv.FormatUint(u.Memory, 10), fmt.Sprintf("%.2f", u.CPUPercent), strconv.FormatUint(u.Restarts, 10), fmt.Sprintf("%.1f", u.UptimeSeconds), u.Status, strconv.FormatBool(u.Changed), u.PreviousState, strings.Join(u.Reasons, "; ")}
			if err := cw.Write(row); err != nil {
				return err
			}
		}
		cw.Flush()
		return cw.Error()
	default:
		fmt.Fprintf(w, "SERVICE SENTINEL  %s  host=%s  total=%d healthy=%d warning=%d critical=%d changed=%d\n", s.Timestamp, s.Host, s.Summary.Total, s.Summary.Healthy, s.Summary.Warning, s.Summary.Critical, s.Summary.Changed)
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "UNIT\tSTATE\tSTATUS\tPID\tRESTARTS\tMEMORY\tCPU%\tDETAILS")
		for _, u := range s.Units {
			details := strings.Join(u.Reasons, "; ")
			if u.Changed {
				details = "changed " + u.PreviousState + " -> " + u.ActiveState + "/" + u.SubState + "; " + details
			}
			fmt.Fprintf(tw, "%s\t%s/%s\t%s\t%d\t%d\t%s\t%.1f\t%s\n", u.Name, u.ActiveState, u.SubState, u.Status, u.PID, u.Restarts, humanBytes(u.Memory), u.CPUPercent, details)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		for _, e := range s.Errors {
			fmt.Fprintln(w, "ERROR:", e)
		}
		fmt.Fprintln(w)
		return nil
	}
}

func humanBytes(v uint64) string {
	if v == 0 {
		return "-"
	}
	f := float64(v)
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	i := 0
	for f >= 1024 && i < len(units)-1 {
		f /= 1024
		i++
	}
	return fmt.Sprintf("%.1f%s", f, units[i])
}
