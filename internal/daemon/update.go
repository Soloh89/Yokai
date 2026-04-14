package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Supervised update flow for drivers / firmware / agent binary.
//
// Why this package exists:
//
// The previous update path on the agent (see internal/agent/updates.go)
// was a fire-and-forget `streamCommandThenReboot`: run the apt or DSU
// command, stream output over SSE, then spawn a goroutine that slept
// 5s and ran `sudo reboot`. If the reboot never completed the device
// was silently dark: no heartbeat poll, no version verification, no
// recovery attempt, no notification. The operator had to physically
// walk to the machine.
//
// The supervised flow here owns the reboot end-to-end from the daemon
// side (which survives the reboot) instead of the agent side (which
// goes down). The agent's upgrade handlers no longer reboot; they just
// apply. The daemon calls the agent's new POST /reboot endpoint once
// the apply has succeeded, then supervises the return-to-service with
// a timeout ladder:
//
//   0–1 min   : expected_down — silent
//   1–3 min   : longer_than_usual (still normal for most reboots)
//   3–10 min  : amber; firmware may still be applying
//   10–20 min : triggers recovery hook (stubbed in this first cut)
//   20–30 min : manual_intervention_needed — operator notify
//   30+ min   : failed — final terminal state
//
// Recovery attempts (iDRAC / BMC power cycle, Wake-on-LAN) are stubbed
// as TODO in this first cut: the supervisor calls into a recovery
// hook at the 10-minute mark but the concrete hook needs per-device
// credentials in the config schema, which is out of scope for this
// PR. The state machine, heartbeat polling and version verification
// are not.
//
// Post-reboot, the supervisor queries the agent's version endpoint
// and compares it to the pre-update snapshot. If the version didn't
// change, the apply silently failed and the job is marked fail_verify
// — critical because apt/DSU can return exit 0 while the install was
// skipped for a dependency reason.

// UpdateKind tags what kind of destructive op is in flight.
type UpdateKind string

const (
	UpdateDrivers  UpdateKind = "drivers"
	UpdateFirmware UpdateKind = "firmware"
	UpdateAgent    UpdateKind = "agent"
)

// UpdateState is one of the states in the supervisor's state machine.
// Clients poll GET /devices/{id}/update/status and render based on
// this value; any state starting with "fail" or "manual" is a
// terminal failure mode that the UI should surface in red.
type UpdateState string

const (
	StatePending          UpdateState = "pending"
	StatePreflight        UpdateState = "preflight"
	StateSnapshot         UpdateState = "snapshot"
	StateApplying         UpdateState = "applying"
	StateRebootTrigger    UpdateState = "reboot_trigger"
	StateWaitingHeartbeat UpdateState = "waiting_heartbeat"
	StateVerifying        UpdateState = "verifying"
	StateSuccess          UpdateState = "success"
	StateFailPreflight    UpdateState = "fail_preflight"
	StateFailSnapshot     UpdateState = "fail_snapshot"
	StateFailApply        UpdateState = "fail_apply"
	StateFailReboot       UpdateState = "fail_reboot"
	StateFailHeartbeat    UpdateState = "fail_heartbeat"
	StateFailVerify       UpdateState = "fail_verify"
	StateManualNeeded     UpdateState = "manual_intervention_needed"
)

// IsTerminal reports whether the state is a stable end-state that
// the supervisor's goroutine has stopped running in. Clients stop
// polling once a job hits a terminal state.
//
// Note that StateManualNeeded is intentionally NOT terminal: it's a
// transient warning ("operator should check the device physically")
// that the heartbeat loop keeps polling through in case a human
// power-cycles the box and it comes back. The true terminal for a
// stuck reboot is StateFailHeartbeat at HardFailAt.
func (s UpdateState) IsTerminal() bool {
	switch s {
	case StateSuccess,
		StateFailPreflight, StateFailSnapshot, StateFailApply,
		StateFailReboot, StateFailHeartbeat, StateFailVerify:
		return true
	}
	return false
}

// Snapshot is the subset of device state captured before and after
// a destructive op. Before is recorded in the snapshot phase; After
// in the verifying phase. The verifier compares the two to confirm
// the update actually took.
type Snapshot struct {
	DriverVersion   string    `json:"driver_version,omitempty"`
	FirmwareVersion string    `json:"firmware_version,omitempty"`
	CapturedAt      time.Time `json:"captured_at"`
}

// UpdateJob is a single supervised update run. Fields are mutated
// under mu; clients should call CopyForJSON to get a safe snapshot.
type UpdateJob struct {
	ID       string     `json:"id"`
	DeviceID string     `json:"device_id"`
	Kind     UpdateKind `json:"kind"`

	State   UpdateState `json:"state"`
	Message string      `json:"message,omitempty"`
	Error   string      `json:"error,omitempty"`

	Before *Snapshot `json:"before,omitempty"`
	After  *Snapshot `json:"after,omitempty"`

	StartedAt   time.Time  `json:"started_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`

	// History is an append-only log of state transitions. Bounded
	// by design — the ladder has ~10 transitions at most.
	History []UpdateEvent `json:"history"`

	mu sync.Mutex
}

// UpdateEvent is a single transition in the history log.
type UpdateEvent struct {
	At      time.Time   `json:"at"`
	State   UpdateState `json:"state"`
	Message string      `json:"message,omitempty"`
}

// transition atomically moves the job into a new state and appends
// an event to History. Callers hold no locks.
func (j *UpdateJob) transition(state UpdateState, msg string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.State = state
	j.Message = msg
	now := time.Now()
	j.UpdatedAt = now
	j.History = append(j.History, UpdateEvent{At: now, State: state, Message: msg})
	if state.IsTerminal() {
		done := now
		j.CompletedAt = &done
	}
}

// fail is a convenience for transitioning to a terminal failure
// state with an error message attached.
func (j *UpdateJob) fail(state UpdateState, err error) error {
	j.mu.Lock()
	j.Error = err.Error()
	j.mu.Unlock()
	j.transition(state, err.Error())
	return err
}

// CopyForJSON returns a pointer to a fresh UpdateJob safe to
// marshal. Returning a pointer (not a value) is deliberate: the
// struct embeds a sync.Mutex, and any by-value return would copy
// the mutex — both a go-vet error and a real race hazard (two
// callers holding independent mutexes each thinking they protect
// the same state is the classic copy-a-lock bug).
//
// The returned *UpdateJob has a zero-value mutex, so it is NOT
// safe to mutate concurrently with the source job; callers should
// treat it as read-only and only use it for JSON serialisation.
func (j *UpdateJob) CopyForJSON() *UpdateJob {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := &UpdateJob{
		ID:        j.ID,
		DeviceID:  j.DeviceID,
		Kind:      j.Kind,
		State:     j.State,
		Message:   j.Message,
		Error:     j.Error,
		StartedAt: j.StartedAt,
		UpdatedAt: j.UpdatedAt,
	}
	if len(j.History) > 0 {
		out.History = make([]UpdateEvent, len(j.History))
		copy(out.History, j.History)
	}
	if j.Before != nil {
		b := *j.Before
		out.Before = &b
	}
	if j.After != nil {
		a := *j.After
		out.After = &a
	}
	if j.CompletedAt != nil {
		c := *j.CompletedAt
		out.CompletedAt = &c
	}
	return out
}

// Timeout ladder constants. Exposed as vars (not consts) so tests
// can override them to run the whole ladder in milliseconds.
var (
	ExpectedDownWindow    = 1 * time.Minute
	LongerThanUsualAt     = 3 * time.Minute
	RecoveryAttemptAt     = 10 * time.Minute
	ManualInterventionAt  = 20 * time.Minute
	HardFailAt            = 30 * time.Minute
	HeartbeatPollInterval = 30 * time.Second
	ApplyTimeout          = 45 * time.Minute
)

// UpdateAPI is the subset of aggregator / agent operations the
// Supervisor needs. Keeping it as an interface lets tests inject
// a mock without spinning up a real agent or a tunnel pool.
type UpdateAPI interface {
	// SnapshotDevice captures current driver + firmware versions.
	SnapshotDevice(deviceID string) (*Snapshot, error)
	// ApplyUpdate runs the apply (no reboot) and blocks until done.
	// Returns an error on non-zero exit or stream failure.
	ApplyUpdate(ctx context.Context, deviceID string, kind UpdateKind) error
	// TriggerReboot tells the agent to reboot. Returns immediately;
	// the agent goroutine schedules the actual reboot after a
	// short delay.
	TriggerReboot(ctx context.Context, deviceID string) error
	// AgentHealthy returns true iff the agent's /health endpoint
	// currently returns 200. Polled during the post-reboot wait.
	AgentHealthy(ctx context.Context, deviceID string) bool
}

// Supervisor owns the in-flight update jobs. Process-wide singleton.
// Its Start method is safe to call concurrently from multiple HTTP
// handlers (one per device).
type Supervisor struct {
	api  UpdateAPI
	mu   sync.Mutex
	jobs map[string]*UpdateJob // keyed by deviceID; at most one in-flight per device
}

// NewSupervisor constructs a supervisor bound to the given
// UpdateAPI. Production code passes AggregatorUpdateAPI; tests
// pass a mock.
func NewSupervisor(api UpdateAPI) *Supervisor {
	return &Supervisor{
		api:  api,
		jobs: make(map[string]*UpdateJob),
	}
}

// GetJob returns the current job for a device (if any). Clients
// poll this via GET /devices/{deviceID}/update/status.
func (s *Supervisor) GetJob(deviceID string) (*UpdateJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[deviceID]
	return j, ok
}

// Start begins a supervised update for the given device. Returns
// immediately with the fresh job; the actual work runs in a
// goroutine. Cancellation via the caller's context aborts the job.
//
// Returns an error if a job is already in flight for this device —
// the caller should surface this to the user as "another update is
// running, wait for it to finish or cancel it first".
func (s *Supervisor) Start(ctx context.Context, deviceID string, kind UpdateKind) (*UpdateJob, error) {
	s.mu.Lock()
	if existing, ok := s.jobs[deviceID]; ok && !existing.State.IsTerminal() {
		s.mu.Unlock()
		return nil, fmt.Errorf("update already in progress for %s (state=%s)", deviceID, existing.State)
	}
	job := &UpdateJob{
		ID:        fmt.Sprintf("%s-%d", deviceID, time.Now().UnixNano()),
		DeviceID:  deviceID,
		Kind:      kind,
		State:     StatePending,
		StartedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	s.jobs[deviceID] = job
	s.mu.Unlock()

	go s.run(ctx, job)
	return job, nil
}

// run is the state machine driver. Each phase transitions the job
// to the next state; any failure transitions to the matching fail_*
// state and returns early.
func (s *Supervisor) run(ctx context.Context, job *UpdateJob) {
	// Phase 1: preflight
	job.transition(StatePreflight, "running pre-flight checks")
	if err := s.preflight(job); err != nil {
		_ = job.fail(StateFailPreflight, err)
		return
	}

	// Phase 2: snapshot — record BEFORE versions.
	job.transition(StateSnapshot, "capturing pre-update snapshot")
	before, err := s.api.SnapshotDevice(job.DeviceID)
	if err != nil {
		_ = job.fail(StateFailSnapshot, err)
		return
	}
	job.mu.Lock()
	job.Before = before
	job.mu.Unlock()

	// Phase 3: apply — agent does NOT reboot anymore; it just
	// applies and returns. The daemon owns reboot timing.
	job.transition(StateApplying, "applying update")
	applyCtx, cancelApply := context.WithTimeout(ctx, ApplyTimeout)
	defer cancelApply()
	if err := s.api.ApplyUpdate(applyCtx, job.DeviceID, job.Kind); err != nil {
		_ = job.fail(StateFailApply, err)
		return
	}

	// Phase 4: trigger reboot via the dedicated endpoint.
	job.transition(StateRebootTrigger, "requesting reboot")
	if err := s.api.TriggerReboot(ctx, job.DeviceID); err != nil {
		_ = job.fail(StateFailReboot, err)
		return
	}

	// Phase 5: supervise the reboot. The part that would have
	// saved the operator from the hard-reboot incident.
	job.transition(StateWaitingHeartbeat, "waiting for device to come back")
	if err := s.waitForHeartbeat(ctx, job); err != nil {
		log.Printf("supervisor: device %s did not recover: %v", job.DeviceID, err)
		return
	}

	// Phase 6: verify — AFTER snapshot and version diff. apt/DSU
	// can return exit 0 for a skipped install so the version diff
	// is the only trustworthy success signal.
	job.transition(StateVerifying, "verifying post-update version")
	after, err := s.api.SnapshotDevice(job.DeviceID)
	if err != nil {
		_ = job.fail(StateFailVerify, fmt.Errorf("post-reboot snapshot failed: %w", err))
		return
	}
	job.mu.Lock()
	job.After = after
	job.mu.Unlock()
	if err := verifyVersionChanged(job.Kind, before, after); err != nil {
		_ = job.fail(StateFailVerify, err)
		return
	}

	// Success.
	job.transition(StateSuccess, "update applied and verified")
}

// preflight runs the pre-apply guards.
//
// TODO (follow-up PR):
//   - out-of-band recovery capability check (iDRAC / BMC / WoL)
//   - batch guard: never run firmware on more than 1 device at a time
//   - disk-space check on the target for firmware staging
func (s *Supervisor) preflight(job *UpdateJob) error {
	switch job.Kind {
	case UpdateDrivers, UpdateFirmware, UpdateAgent:
		return nil
	default:
		return fmt.Errorf("unknown update kind %q", job.Kind)
	}
}

// waitForHeartbeat implements the timeout ladder. Every
// HeartbeatPollInterval it checks the agent's /health; on the first
// 200 the job proceeds to verification. If the full HardFailAt
// window passes without a successful poll, the job is marked
// fail_heartbeat.
//
// TODO: at RecoveryAttemptAt, call a recovery hook (BMC power
// cycle, Wake-on-LAN). The hook interface needs per-device creds in
// the config schema — deferred.
func (s *Supervisor) waitForHeartbeat(ctx context.Context, job *UpdateJob) error {
	start := time.Now()
	// Give the device a beat to actually start shutting down
	// before we probe. Without this we'd mis-report the in-progress
	// reboot as "still up".
	select {
	case <-time.After(ExpectedDownWindow / 10):
	case <-ctx.Done():
		return job.fail(StateFailHeartbeat, ctx.Err())
	}

	ticker := time.NewTicker(HeartbeatPollInterval)
	defer ticker.Stop()

	recoveryAttempted := false
	var lastStateMsg string
	for {
		select {
		case <-ctx.Done():
			return job.fail(StateFailHeartbeat, ctx.Err())
		case <-ticker.C:
			if s.api.AgentHealthy(ctx, job.DeviceID) {
				job.transition(StateWaitingHeartbeat, "device responded — proceeding to verify")
				return nil
			}

			elapsed := time.Since(start)
			msg := progressMessage(elapsed)
			if msg != lastStateMsg {
				job.transition(StateWaitingHeartbeat, msg)
				lastStateMsg = msg
			}

			switch {
			case elapsed >= HardFailAt:
				return job.fail(StateFailHeartbeat, fmt.Errorf("device did not return heartbeat within %s", HardFailAt))
			case elapsed >= ManualInterventionAt:
				job.transition(StateManualNeeded, "device not responding — check physical status")
				// Keep polling; operator may manually power back on.
			case elapsed >= RecoveryAttemptAt && !recoveryAttempted:
				// TODO: call recovery hooks. Log once and mark so
				// we don't spam attempts on every tick.
				log.Printf("supervisor: device %s missed recovery window at %s (recovery hooks not yet implemented)", job.DeviceID, elapsed)
				recoveryAttempted = true
			}
		}
	}
}

// progressMessage returns a human-readable status string for the
// current elapsed time during the heartbeat wait.
func progressMessage(elapsed time.Duration) string {
	switch {
	case elapsed < ExpectedDownWindow:
		return "rebooting (normal window)"
	case elapsed < LongerThanUsualAt:
		return "rebooting (still within expected window)"
	case elapsed < RecoveryAttemptAt:
		return "rebooting is taking longer than usual — firmware may still be applying"
	case elapsed < ManualInterventionAt:
		return "device has not returned — recovery window"
	case elapsed < HardFailAt:
		return "device not responding — manual intervention may be required"
	default:
		return "device did not return within the timeout"
	}
}

// verifyVersionChanged confirms that the relevant version string
// actually changed between the Before and After snapshots. apt and
// DSU can silently return exit 0 for a skipped install, so a
// matching version after the reboot means the apply did NOT take.
func verifyVersionChanged(kind UpdateKind, before, after *Snapshot) error {
	if before == nil || after == nil {
		return errors.New("missing snapshot data")
	}
	switch kind {
	case UpdateDrivers:
		if before.DriverVersion == "" {
			return nil // no baseline — treat as ok
		}
		if before.DriverVersion == after.DriverVersion {
			return fmt.Errorf("driver version did not change (still %q) — apply likely skipped", after.DriverVersion)
		}
	case UpdateFirmware:
		if before.FirmwareVersion == "" {
			return nil
		}
		if before.FirmwareVersion == after.FirmwareVersion {
			return fmt.Errorf("firmware version did not change (still %q) — apply likely skipped", after.FirmwareVersion)
		}
	case UpdateAgent:
		// Agent version not in the snapshot yet — TODO.
	}
	return nil
}

// ─────────────────────────────────────────────────────────────────────
// Adapter: wraps the Aggregator so Supervisor can use it in
// production. Tests inject their own UpdateAPI instead.
// ─────────────────────────────────────────────────────────────────────

// AggregatorUpdateAPI adapts an Aggregator (the real thing) to the
// UpdateAPI interface the Supervisor consumes.
type AggregatorUpdateAPI struct {
	Agg *Aggregator
}

func (a *AggregatorUpdateAPI) agentURL(deviceID, path string) (string, error) {
	localPort := a.Agg.tunnels.LocalPort(deviceID)
	if localPort == 0 {
		return "", fmt.Errorf("device %s is not connected", deviceID)
	}
	return fmt.Sprintf("http://localhost:%d%s", localPort, path), nil
}

// SnapshotDevice queries the agent for the current driver and
// firmware versions. Best-effort — if either query fails, the field
// is left empty and the verifier skips that field.
func (a *AggregatorUpdateAPI) SnapshotDevice(deviceID string) (*Snapshot, error) {
	snap := &Snapshot{CapturedAt: time.Now()}

	if u, err := a.agentURL(deviceID, "/drivers"); err == nil {
		if resp, err := a.Agg.agentDo("GET", u, deviceID, nil); err == nil {
			func() {
				defer func() { _ = resp.Body.Close() }()
				if resp.StatusCode == http.StatusOK {
					var di struct {
						CurrentVersion string `json:"current_version"`
					}
					if json.NewDecoder(resp.Body).Decode(&di) == nil {
						snap.DriverVersion = strings.TrimSpace(di.CurrentVersion)
					}
				}
			}()
		}
	}

	if u, err := a.agentURL(deviceID, "/firmware"); err == nil {
		if resp, err := a.Agg.agentDo("GET", u, deviceID, nil); err == nil {
			func() {
				defer func() { _ = resp.Body.Close() }()
				if resp.StatusCode == http.StatusOK {
					var fi struct {
						CurrentBIOS string `json:"current_bios"`
					}
					if json.NewDecoder(resp.Body).Decode(&fi) == nil {
						snap.FirmwareVersion = strings.TrimSpace(fi.CurrentBIOS)
					}
				}
			}()
		}
	}

	return snap, nil
}

// ApplyUpdate calls the agent's upgrade endpoint (SSE stream) and
// blocks until it sees a `done` event or the stream ends. Returns
// an error on HTTP failure or on any error event.
func (a *AggregatorUpdateAPI) ApplyUpdate(ctx context.Context, deviceID string, kind UpdateKind) error {
	var path string
	switch kind {
	case UpdateDrivers:
		path = "/drivers/upgrade"
	case UpdateFirmware:
		path = "/firmware/upgrade"
	default:
		return fmt.Errorf("unsupported update kind for apply: %q", kind)
	}

	u, err := a.agentURL(deviceID, path)
	if err != nil {
		return err
	}

	req, err := a.Agg.agentRequest("GET", u, deviceID, nil)
	if err != nil {
		return err
	}
	req = req.WithContext(ctx)
	req.Header.Set("Accept", "text/event-stream")

	// The apply is long-running — default aggregator client's 10s
	// timeout is wildly too short. Dedicated long-lived client.
	longClient := &http.Client{Timeout: ApplyTimeout}
	resp, err := longClient.Do(req)
	if err != nil {
		return fmt.Errorf("apply request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("apply returned %d: %s", resp.StatusCode, string(body))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)
	var sawError bool
	var errMsg string
	var eventKind string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			eventKind = strings.TrimPrefix(line, "event: ")
			continue
		}
		if strings.HasPrefix(line, "data: ") && eventKind == "error" {
			sawError = true
			errMsg = strings.TrimPrefix(line, "data: ")
			eventKind = ""
			continue
		}
		if line == "" {
			eventKind = ""
		}
	}
	if sawError {
		return fmt.Errorf("agent apply reported error: %s", errMsg)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("apply stream read: %w", err)
	}
	return nil
}

// TriggerReboot calls the agent's POST /reboot endpoint.
func (a *AggregatorUpdateAPI) TriggerReboot(ctx context.Context, deviceID string) error {
	u, err := a.agentURL(deviceID, "/reboot")
	if err != nil {
		return err
	}
	req, err := a.Agg.agentRequest("POST", u, deviceID, nil)
	if err != nil {
		return err
	}
	req = req.WithContext(ctx)
	resp, err := a.Agg.client.Do(req)
	if err != nil {
		return fmt.Errorf("reboot request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("reboot returned %d: %s", resp.StatusCode, string(body))
	}
	return nil
}

// AgentHealthy probes /health on the tunnel-local port. Returns
// false on any error or non-200. Short 5s timeout is deliberate — a
// slow response during reboot probably means the device is still
// coming up and we should let the next tick retry.
func (a *AggregatorUpdateAPI) AgentHealthy(ctx context.Context, deviceID string) bool {
	u, err := a.agentURL(deviceID, "/health")
	if err != nil {
		return false
	}
	req, err := a.Agg.agentRequest("GET", u, deviceID, nil)
	if err != nil {
		return false
	}
	healthCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req = req.WithContext(healthCtx)
	resp, err := a.Agg.client.Do(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode == http.StatusOK
}
