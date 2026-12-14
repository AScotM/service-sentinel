package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseProperties(t *testing.T) {
	p := parseProperties("ActiveState=active\nDescription=hello=world\nNRestarts=4\n")
	if p["Description"] != "hello=world" || uintProperty(p, "NRestarts") != 4 {
		t.Fatalf("unexpected properties: %#v", p)
	}
}
func TestEvaluate(t *testing.T) {
	u := Unit{Name: "x.service", ActiveState: "failed", LoadState: "loaded", Restarts: 5}
	evaluate(&u, Config{MaxRestarts: 3}, SavedUnit{}, false, 0)
	if u.Status != "critical" || len(u.Reasons) < 2 {
		t.Fatalf("unexpected evaluation: %#v", u)
	}
}
func TestChangesAndCPU(t *testing.T) {
	u := Unit{Name: "x.service", ActiveState: "active", SubState: "running", Restarts: 2, CPUUsageNS: 2_000_000_000}
	old := SavedUnit{ActiveState: "active", SubState: "running", Restarts: 1, CPUUsageNS: 1_000_000_000}
	evaluate(&u, Config{}, old, true, 2)
	if !u.Changed || u.CPUPercent != 50 || u.Status != "warning" {
		t.Fatalf("unexpected change: %#v", u)
	}
}
func TestStateRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	state := SavedState{Version: 1, Timestamp: "2026-10-19T12:00:00Z", Units: map[string]SavedUnit{"x.service": {ActiveState: "active"}}}
	if err := storeState(path, state); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadState(path)
	if err != nil || loaded.Units["x.service"].ActiveState != "active" {
		t.Fatalf("bad state: %#v %v", loaded, err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("bad permissions: %v %v", info, err)
	}
}
func TestRenderJSON(t *testing.T) {
	var b strings.Builder
	if err := render(&b, nil, "json", Snapshot{Host: "test", Units: []Unit{}}); err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(b.String()), &m); err != nil {
		t.Fatal(err)
	}
}
func TestNormalizeUnit(t *testing.T) {
	if normalizeUnit("sshd") != "sshd.service" || normalizeUnit("dbus.service") != "dbus.service" {
		t.Fatal("normalization failed")
	}
}

func TestMetricAvailability(t *testing.T) {
	for _, s := range []string{"", "infinity", "[not set]", "18446744073709551615"} {
		if _, ok := metric(s); ok {
			t.Fatalf("unexpected metric %q", s)
		}
	}
	if n, ok := metric("0"); !ok || n != 0 {
		t.Fatal("zero must be available")
	}
}
func TestInvocationReset(t *testing.T) {
	u := Unit{ActiveState: "active", Invocation: "new", CPUUsageNS: 200, Available: map[string]bool{"CPUUsageNSec": true}}
	old := SavedUnit{Invocation: "old", CPUUsageNS: 100, Available: u.Available}
	evaluate(&u, Config{}, old, true, 1)
	if u.CPUValid {
		t.Fatal("cross-invocation CPU delta")
	}
}
func TestDependencyCorrelation(t *testing.T) {
	units := []Unit{{Name: "a.service", Status: "healthy", Requires: []string{"b.service"}}, {Name: "b.service", ActiveState: "failed", Status: "critical"}}
	correlate(units)
	if units[0].Status != "warning" {
		t.Fatal("missing warning")
	}
}
func TestInvalidCPU(t *testing.T) {
	var b strings.Builder
	if run([]string{"--max-cpu=NaN"}, &b, &b) != 2 {
		t.Fatal("accepted NaN")
	}
}
