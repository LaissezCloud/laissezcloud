package ea

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func newSteppedEA(t *testing.T, every int64) (*EA, *int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	passes := 0
	e := &EA{
		opts:   Options{StepDriven: true},
		growQ:  newQueue(),
		shrkQ:  newQueue(),
		pokeCh: make(chan struct{}, 1),
		stepCh: make(chan chan struct{}),
		every:  every,
		ctx:    ctx,
	}
	e.passFn = func() { passes++ }
	go e.runStepped()
	return e, &passes
}

func step(t *testing.T, e *EA) {
	t.Helper()
	rr := httptest.NewRecorder()
	e.handleStep()(rr, httptest.NewRequest(http.MethodPost, "/step", nil))
	if rr.Code != http.StatusNoContent {
		t.Fatalf("step status %d", rr.Code)
	}
}

// The EA passes at fixed simulator ticks (0, every, 2*every, ...), however
// long the steps take in wall time, and /step returns only after the pass.
func TestSteppedPassesOnTickGrid(t *testing.T) {
	e, passes := newSteppedEA(t, 10)
	for i := 0; i < 25; i++ {
		step(t, e)
		if i == 3 {
			time.Sleep(30 * time.Millisecond) // a slow tick must not add a pass
		}
	}
	if *passes != 3 { // ticks 0, 10, 20
		t.Fatalf("passes = %d, want 3", *passes)
	}
}

// A grow queued during a tick is processed by that tick's step, and
// enqueueing does not start a pass by itself.
func TestSteppedQueuedRequestRunsAtThisTick(t *testing.T) {
	e, passes := newSteppedEA(t, 10)
	step(t, e) // tick 0: regular pass
	rr := httptest.NewRecorder()
	e.handleEnqueue(e.growQ)(rr, httptest.NewRequest(http.MethodPost, "/grow", bytes.NewBufferString(`[{"NodeType":"H100","Locality":"Anywhere"}]`)))
	if len(e.pokeCh) != 0 {
		t.Fatalf("enqueue poked the loop in StepDriven mode")
	}
	if *passes != 1 {
		t.Fatalf("enqueue ran a pass by itself")
	}
	e.passFn = func() { *passes++; e.growQ.popAll() }
	step(t, e) // tick 1: queued request -> pass
	step(t, e) // tick 2: nothing queued, off-cadence -> no pass
	if *passes != 2 {
		t.Fatalf("passes = %d, want 2", *passes)
	}
}

// Post-fill protection counts steps, not wall time.
func TestSteppedProtectionCountsSteps(t *testing.T) {
	e := &EA{opts: Options{StepDriven: true}, every: 10}
	e.steps.Store(5)
	hn := HeldNode{protectUntil: time.Now().Add(-time.Hour), protectStep: 5 + 10}
	if !e.protectedNow(hn) {
		t.Fatal("not protected right after the fill")
	}
	e.steps.Store(15)
	if e.protectedNow(hn) {
		t.Fatal("still protected at the first regular pass after the fill")
	}
}

func TestStepPeriod(t *testing.T) {
	t.Setenv("LFC_SIM_TICK_MS", "")
	if got := stepPeriod(Options{TickInterval: time.Second}); got != 10 {
		t.Fatalf("1s / 100ms = %d, want 10", got)
	}
	if got := stepPeriod(Options{TickInterval: 3 * time.Second}); got != 30 {
		t.Fatalf("3s = %d, want 30", got)
	}
	t.Setenv("LFC_SIM_TICK_MS", "50")
	if got := stepPeriod(Options{TickInterval: time.Second}); got != 20 {
		t.Fatalf("1s / 50ms = %d, want 20", got)
	}
	if got := stepPeriod(Options{TickInterval: time.Second, StepPeriod: 4}); got != 4 {
		t.Fatalf("override = %d", got)
	}
}
