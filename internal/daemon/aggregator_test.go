package daemon

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/spencerbull/yokai/internal/config"
)

// newTestAggregator returns an aggregator with an empty config and tunnel
// pool — enough to exercise the metric-cache bookkeeping without hitting
// a real HTTP client.
func newTestAggregator() *Aggregator {
	cfg := &config.Config{}
	return NewAggregator(cfg, NewTunnelPool(cfg))
}

// TestSetDeviceOfflineClearsMetrics is the regression test for the
// "offline devices showing live metrics" bug. Before the fix, an agent
// that transitioned from online → offline kept its last successful poll
// payload in the cache, and the daemon returned it to clients alongside
// `"online": false`. The UI rendered it as live.
//
// After the fix, every metric field on an offline device must serialise
// to JSON `null`, never to the stale values. We assert by marshalling
// the cached AgentMetrics and inspecting the wire format directly.
func TestSetDeviceOfflineClearsMetrics(t *testing.T) {
	a := newTestAggregator()

	// Seed a "previous successful poll" for the device.
	a.metrics["gb10"] = &AgentMetrics{
		DeviceID:   "gb10",
		Timestamp:  time.Now().Add(-30 * time.Second),
		LastSeen:   time.Now().Add(-30 * time.Second),
		Online:     true,
		CPU:        json.RawMessage(`{"percent":42.5}`),
		RAM:        json.RawMessage(`{"percent":71.2,"total_mb":128000,"used_mb":91100}`),
		Swap:       json.RawMessage(`{"total_mb":16000,"used_mb":2000}`),
		Disk:       json.RawMessage(`{"total_gb":1877,"used_gb":500,"free_gb":1377}`),
		GPUs:       json.RawMessage(`[{"name":"NVIDIA GB10","utilization_percent":87}]`),
		Containers: json.RawMessage(`[{"name":"vllm","cpu_percent":12}]`),
	}

	// Device goes offline.
	a.setDeviceOffline("gb10")

	got, ok := a.metrics["gb10"]
	if !ok {
		t.Fatalf("expected gb10 to still be in the cache after going offline")
	}
	if got.Online {
		t.Errorf("expected Online=false, got true")
	}

	// Each metric field must now serialise to JSON `null`, not the
	// stale value that was in place before the offline transition.
	cases := []struct {
		name string
		raw  json.RawMessage
	}{
		{"cpu", got.CPU},
		{"ram", got.RAM},
		{"swap", got.Swap},
		{"disk", got.Disk},
		{"gpus", got.GPUs},
		{"containers", got.Containers},
	}
	for _, c := range cases {
		if string(c.raw) != "null" {
			t.Errorf("%s: expected `null`, got %q", c.name, string(c.raw))
		}
	}

	// Full marshal check — the JSON response returned to clients must
	// contain "online":false and every metric field must be explicit
	// null. This is the exact thing the HTTP handler emits.
	buf, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	wire := string(buf)
	for _, needle := range []string{
		`"online":false`,
		`"cpu":null`,
		`"ram":null`,
		`"swap":null`,
		`"disk":null`,
		`"gpus":null`,
		`"containers":null`,
	} {
		if !strings.Contains(wire, needle) {
			t.Errorf("wire JSON missing %q: %s", needle, wire)
		}
	}
	// Nothing suspicious should leak through — no percentage, no vllm
	// container name, no GPU model. If any of these show up, the stale
	// values are still hitting the wire and the regression is back.
	for _, needle := range []string{"42.5", "71.2", "NVIDIA GB10", "vllm"} {
		if strings.Contains(wire, needle) {
			t.Errorf("stale data leaked to wire (%q): %s", needle, wire)
		}
	}
}

// TestSetDeviceOfflinePreservesLastSeen asserts the LastSeen timestamp
// survives the offline transition so the UI can render "last seen Nm
// ago" without needing any of the other metric values.
func TestSetDeviceOfflinePreservesLastSeen(t *testing.T) {
	a := newTestAggregator()
	lastHealthy := time.Now().Add(-5 * time.Minute)
	a.metrics["gb10"] = &AgentMetrics{
		DeviceID:  "gb10",
		Timestamp: lastHealthy,
		LastSeen:  lastHealthy,
		Online:    true,
		CPU:       json.RawMessage(`{"percent":10}`),
	}

	a.setDeviceOffline("gb10")

	got := a.metrics["gb10"]
	if got.LastSeen.IsZero() {
		t.Error("expected LastSeen to be preserved, got zero time")
	}
	if !got.LastSeen.Equal(lastHealthy) {
		t.Errorf("expected LastSeen=%v, got %v", lastHealthy, got.LastSeen)
	}
	if got.Timestamp.Equal(lastHealthy) {
		t.Error("expected Timestamp to advance past LastSeen when going offline")
	}
}

// TestSetDeviceOfflineBrandNewDevice asserts that a device that has
// never been successfully polled still gets a valid offline entry when
// the first poll attempt fails — zero LastSeen, explicit null fields.
func TestSetDeviceOfflineBrandNewDevice(t *testing.T) {
	a := newTestAggregator()

	a.setDeviceOffline("never-bootstrapped")

	got, ok := a.metrics["never-bootstrapped"]
	if !ok {
		t.Fatal("expected entry to be created for brand-new offline device")
	}
	if got.Online {
		t.Error("expected Online=false")
	}
	if !got.LastSeen.IsZero() {
		t.Errorf("expected LastSeen=zero for never-seen device, got %v", got.LastSeen)
	}
	if string(got.CPU) != "null" {
		t.Errorf("expected CPU=null for brand-new offline device, got %q", string(got.CPU))
	}
}
