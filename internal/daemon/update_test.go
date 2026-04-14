package daemon

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// mockUpdateAPI is a deterministic UpdateAPI implementation used by
// the supervisor state-machine tests. Each test configures the
// behaviour it wants (e.g. ApplyUpdate returns an error, AgentHealthy
// flips after N polls) by setting the exported fields before calling
// Supervisor.Start.
type mockUpdateAPI struct {
	snapshotCalls int32
	applyCalls    int32
	rebootCalls   int32
	healthCalls   int32

	// snapshots is the sequence returned by SnapshotDevice on
	// successive calls. First call → Before snapshot. Second call →
	// After snapshot.
	snapshots []*Snapshot

	applyErr  error
	rebootErr error

	// healthyAfter is the number of AgentHealthy calls after which
	// the mock starts returning true. 0 = always healthy from the
	// first call. -1 = never healthy.
	healthyAfter int32

	// snapshotErrOn is the 1-indexed call number that should return
	// an error. 0 = never.
	snapshotErrOn int32
}

func (m *mockUpdateAPI) SnapshotDevice(deviceID string) (*Snapshot, error) {
	n := atomic.AddInt32(&m.snapshotCalls, 1)
	if m.snapshotErrOn != 0 && n == m.snapshotErrOn {
		return nil, errors.New("snapshot failed")
	}
	if int(n-1) < len(m.snapshots) {
		return m.snapshots[n-1], nil
	}
	return &Snapshot{CapturedAt: time.Now()}, nil
}

func (m *mockUpdateAPI) ApplyUpdate(ctx context.Context, deviceID string, kind UpdateKind) error {
	atomic.AddInt32(&m.applyCalls, 1)
	return m.applyErr
}

func (m *mockUpdateAPI) TriggerReboot(ctx context.Context, deviceID string) error {
	atomic.AddInt32(&m.rebootCalls, 1)
	return m.rebootErr
}

func (m *mockUpdateAPI) AgentHealthy(ctx context.Context, deviceID string) bool {
	n := atomic.AddInt32(&m.healthCalls, 1)
	if m.healthyAfter < 0 {
		return false
	}
	return n > m.healthyAfter
}

// waitForTerminal polls the supervisor until the job reaches any
// terminal state, or the deadline expires. Returns the final state or
// fails the test if we time out.
func waitForTerminal(t *testing.T, sup *Supervisor, deviceID string, deadline time.Duration) UpdateState {
	t.Helper()
	start := time.Now()
	for time.Since(start) < deadline {
		if job, ok := sup.GetJob(deviceID); ok {
			job.mu.Lock()
			state := job.State
			job.mu.Unlock()
			if state.IsTerminal() {
				return state
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for terminal state on %s", deviceID)
	return ""
}

// shrinkLadder sets every timeout constant to a few milliseconds so
// the tests exercise the whole state machine in well under a second.
// Call defer restore() to put them back.
func shrinkLadder(t *testing.T) func() {
	t.Helper()
	origExpected := ExpectedDownWindow
	origLonger := LongerThanUsualAt
	origRecovery := RecoveryAttemptAt
	origManual := ManualInterventionAt
	origHard := HardFailAt
	origPoll := HeartbeatPollInterval

	ExpectedDownWindow = 10 * time.Millisecond
	LongerThanUsualAt = 20 * time.Millisecond
	RecoveryAttemptAt = 40 * time.Millisecond
	ManualInterventionAt = 80 * time.Millisecond
	HardFailAt = 150 * time.Millisecond
	HeartbeatPollInterval = 5 * time.Millisecond

	return func() {
		ExpectedDownWindow = origExpected
		LongerThanUsualAt = origLonger
		RecoveryAttemptAt = origRecovery
		ManualInterventionAt = origManual
		HardFailAt = origHard
		HeartbeatPollInterval = origPoll
	}
}

func TestSupervisorHappyPath(t *testing.T) {
	defer shrinkLadder(t)()

	mock := &mockUpdateAPI{
		snapshots: []*Snapshot{
			{DriverVersion: "550.54.15"},
			{DriverVersion: "560.28.03"},
		},
		healthyAfter: 2, // skip 2 polls, then respond healthy
	}
	sup := NewSupervisor(mock)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	job, err := sup.Start(ctx, "dev1", UpdateDrivers)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if job.ID == "" {
		t.Error("expected job ID to be set")
	}

	final := waitForTerminal(t, sup, "dev1", 2*time.Second)
	if final != StateSuccess {
		t.Errorf("expected StateSuccess, got %s", final)
	}

	// All phases ran at least once.
	if atomic.LoadInt32(&mock.snapshotCalls) != 2 {
		t.Errorf("expected 2 snapshot calls (before + after), got %d", mock.snapshotCalls)
	}
	if atomic.LoadInt32(&mock.applyCalls) != 1 {
		t.Errorf("expected 1 apply call, got %d", mock.applyCalls)
	}
	if atomic.LoadInt32(&mock.rebootCalls) != 1 {
		t.Errorf("expected 1 reboot call, got %d", mock.rebootCalls)
	}
	if atomic.LoadInt32(&mock.healthCalls) < 3 {
		t.Errorf("expected at least 3 health calls, got %d", mock.healthCalls)
	}

	snap := job.CopyForJSON()
	if snap.Before == nil || snap.Before.DriverVersion != "550.54.15" {
		t.Error("Before snapshot missing or wrong")
	}
	if snap.After == nil || snap.After.DriverVersion != "560.28.03" {
		t.Error("After snapshot missing or wrong")
	}
	if snap.CompletedAt == nil {
		t.Error("CompletedAt should be set on success")
	}
}

func TestSupervisorFailsWhenApplyErrors(t *testing.T) {
	defer shrinkLadder(t)()

	mock := &mockUpdateAPI{
		snapshots: []*Snapshot{{DriverVersion: "550.54.15"}},
		applyErr:  errors.New("apt returned exit 100"),
	}
	sup := NewSupervisor(mock)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := sup.Start(ctx, "dev1", UpdateDrivers)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	final := waitForTerminal(t, sup, "dev1", 2*time.Second)
	if final != StateFailApply {
		t.Errorf("expected StateFailApply, got %s", final)
	}

	// Reboot must NOT have been called after a failed apply.
	if atomic.LoadInt32(&mock.rebootCalls) != 0 {
		t.Errorf("expected 0 reboot calls after failed apply, got %d", mock.rebootCalls)
	}

	job, _ := sup.GetJob("dev1")
	snap := job.CopyForJSON()
	if !strings.Contains(snap.Error, "apt returned exit 100") {
		t.Errorf("expected error text in job.Error, got %q", snap.Error)
	}
}

func TestSupervisorFailsWhenVersionUnchanged(t *testing.T) {
	defer shrinkLadder(t)()

	// Same driver version before and after — apply was silently
	// skipped (apt exit 0 but no actual install). Verifier must
	// catch this.
	mock := &mockUpdateAPI{
		snapshots: []*Snapshot{
			{DriverVersion: "550.54.15"},
			{DriverVersion: "550.54.15"},
		},
		healthyAfter: 1,
	}
	sup := NewSupervisor(mock)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := sup.Start(ctx, "dev1", UpdateDrivers)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	final := waitForTerminal(t, sup, "dev1", 2*time.Second)
	if final != StateFailVerify {
		t.Errorf("expected StateFailVerify, got %s", final)
	}

	job, _ := sup.GetJob("dev1")
	snap := job.CopyForJSON()
	if !strings.Contains(snap.Error, "did not change") {
		t.Errorf("expected version-unchanged error, got %q", snap.Error)
	}
}

func TestSupervisorHeartbeatTimeout(t *testing.T) {
	defer shrinkLadder(t)()

	mock := &mockUpdateAPI{
		snapshots:    []*Snapshot{{DriverVersion: "550.54.15"}},
		healthyAfter: -1, // never healthy
	}
	sup := NewSupervisor(mock)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := sup.Start(ctx, "dev1", UpdateDrivers)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	final := waitForTerminal(t, sup, "dev1", 2*time.Second)
	if final != StateFailHeartbeat {
		t.Errorf("expected StateFailHeartbeat, got %s", final)
	}

	// History should contain the progression through progress
	// messages — at minimum we expect multiple WaitingHeartbeat
	// transitions with different messages before the fail.
	job, _ := sup.GetJob("dev1")
	snap := job.CopyForJSON()
	var waitMsgs int
	for _, ev := range snap.History {
		if ev.State == StateWaitingHeartbeat {
			waitMsgs++
		}
	}
	if waitMsgs < 2 {
		t.Errorf("expected at least 2 WaitingHeartbeat transitions showing ladder progression, got %d", waitMsgs)
	}
}

func TestSupervisorRejectsConcurrentJob(t *testing.T) {
	defer shrinkLadder(t)()

	// Make the first job hang at the heartbeat phase so we can try
	// to start a second one while it's in flight.
	mock := &mockUpdateAPI{
		snapshots:    []*Snapshot{{DriverVersion: "550.54.15"}},
		healthyAfter: -1,
	}
	sup := NewSupervisor(mock)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := sup.Start(ctx, "dev1", UpdateDrivers)
	if err != nil {
		t.Fatalf("first Start: %v", err)
	}

	// Give the first job enough time to advance past preflight into
	// the heartbeat wait.
	time.Sleep(20 * time.Millisecond)

	_, err = sup.Start(ctx, "dev1", UpdateDrivers)
	if err == nil {
		t.Error("expected second Start to return 'already in progress' error")
	}
	if err != nil && !strings.Contains(err.Error(), "already in progress") {
		t.Errorf("expected 'already in progress' error, got %v", err)
	}
}

func TestSupervisorAllowsNewJobAfterTerminal(t *testing.T) {
	defer shrinkLadder(t)()

	mock := &mockUpdateAPI{
		snapshots: []*Snapshot{
			{DriverVersion: "550.54.15"},
			{DriverVersion: "560.28.03"},
		},
		healthyAfter: 1,
	}
	sup := NewSupervisor(mock)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := sup.Start(ctx, "dev1", UpdateDrivers)
	if err != nil {
		t.Fatalf("first Start: %v", err)
	}
	if final := waitForTerminal(t, sup, "dev1", 2*time.Second); final != StateSuccess {
		t.Fatalf("first job expected StateSuccess, got %s", final)
	}

	// Queue a second apply + verify with fresh snapshots.
	mock.snapshots = append(mock.snapshots,
		&Snapshot{DriverVersion: "560.28.03"},
		&Snapshot{DriverVersion: "570.01.00"},
	)
	_, err = sup.Start(ctx, "dev1", UpdateDrivers)
	if err != nil {
		t.Errorf("expected second Start to succeed after first job was terminal, got %v", err)
	}
}
