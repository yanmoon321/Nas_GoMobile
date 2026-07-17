package nasapp

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

type recordingIdentifyInvalidator struct {
	mu     sync.Mutex
	calls  int
	err    error
	events *[]string
}

type blockingFailingIdentifyInvalidator struct {
	started chan struct{}
	release <-chan struct{}
	err     error
	once    sync.Once
	mu      sync.Mutex
	calls   int
}

func (i *blockingFailingIdentifyInvalidator) invalidateIdentifyCandidates() (int, error) {
	i.mu.Lock()
	i.calls++
	i.mu.Unlock()
	i.once.Do(func() { close(i.started) })
	<-i.release
	return 0, i.err
}

func (i *blockingFailingIdentifyInvalidator) callCount() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.calls
}

func (i *recordingIdentifyInvalidator) invalidateIdentifyCandidates() (int, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.calls++
	if i.events != nil {
		*i.events = append(*i.events, "invalidate")
	}
	return 0, i.err
}

func (i *recordingIdentifyInvalidator) callCount() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.calls
}

func TestIdentifyNetworkChangeCoordinatorOrdersDrainInvalidateRefreshFinish(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	events := make([]string, 0, 2)
	invalidator := &recordingIdentifyInvalidator{events: &events}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- rounds.withCurrent(context.Background(), initial, func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
	}()
	<-commitStarted

	transitionDone := make(chan error, 1)
	go func() {
		transitionDone <- coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(context.Context) error {
			events = append(events, "refresh")
			return nil
		})
	}()
	select {
	case err := <-transitionDone:
		t.Fatalf("transition passed active commit: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if got := invalidator.callCount(); got != 0 {
		t.Fatalf("invalidate ran before drain: %d", got)
	}
	close(releaseCommit)
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := <-transitionDone; err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, []string{"invalidate", "refresh"}) {
		t.Fatalf("events = %v", events)
	}
	if current := rounds.current(); current.hostInstanceID != initial.hostInstanceID || current.networkRound != 2 {
		t.Fatalf("current round = %+v", current)
	}
}

func TestIdentifyNetworkChangeCoordinatorRetriesRefreshWithoutRepeatingInvalidation(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidator := &recordingIdentifyInvalidator{}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	refreshCalls := 0
	refresh := func(context.Context) error {
		refreshCalls++
		if refreshCalls == 1 {
			return errors.New("listener refresh failed")
		}
		return nil
	}
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, refresh); err == nil {
		t.Fatal("first refresh unexpectedly succeeded")
	}
	if got := rounds.current(); got != (identifyObservationRound{}) {
		t.Fatalf("failed refresh reopened round: %+v", got)
	}
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, refresh); err != nil {
		t.Fatal(err)
	}
	if invalidator.callCount() != 1 || refreshCalls != 2 {
		t.Fatalf("invalidate=%d refresh=%d", invalidator.callCount(), refreshCalls)
	}
	if current := rounds.current(); current.networkRound != 2 {
		t.Fatalf("retry advanced round again: %+v", current)
	}
}

func TestIdentifyNetworkChangeCoordinatorRejectsMismatchedPendingMode(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidator := &recordingIdentifyInvalidator{}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	refreshErr := errors.New("refresh failed")
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(context.Context) error { return refreshErr }); !errors.Is(err, refreshErr) {
		t.Fatalf("first error = %v", err)
	}
	if err := coordinator.run(context.Background(), identifyRefreshModeManual, func(context.Context) error { return nil }); !errors.Is(err, errIdentifyNetworkChangeModeMismatch) {
		t.Fatalf("mode mismatch error = %v", err)
	}
	if invalidator.callCount() != 1 {
		t.Fatalf("mismatched retry repeated invalidation: %d", invalidator.callCount())
	}
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestIdentifyNetworkChangeCoordinatorRetainsTransitionAfterDrainCancellation(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidator := &recordingIdentifyInvalidator{}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	go func() {
		_ = rounds.withCurrent(context.Background(), initial, func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
	}()
	<-commitStarted
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := coordinator.run(ctx, identifyRefreshModeNetworkChange, func(context.Context) error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain cancellation = %v", err)
	}
	close(releaseCommit)
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if invalidator.callCount() != 1 || rounds.current().networkRound != 2 {
		t.Fatalf("retry state: invalidations=%d round=%+v", invalidator.callCount(), rounds.current())
	}
}

func TestIdentifyNetworkChangeCoordinatorStopClearsPendingWithoutReopening(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidator := &recordingIdentifyInvalidator{}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(context.Context) error { return errors.New("refresh failed") }); err == nil {
		t.Fatal("refresh unexpectedly succeeded")
	}
	if err := coordinator.stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := rounds.current(); got != (identifyObservationRound{}) {
		t.Fatalf("stop reopened round: %+v", got)
	}
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(context.Context) error { return nil }); !errors.Is(err, errIdentifyNetworkRoundUnavailable) {
		t.Fatalf("stopped coordinator run error = %v", err)
	}
}

func TestIdentifyNetworkChangeCoordinatorDoesNotReplayFailedInvalidation(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidateErr := errors.New("identify generation poisoned")
	invalidator := &recordingIdentifyInvalidator{err: invalidateErr}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	refreshCalls := 0
	refresh := func(context.Context) error {
		refreshCalls++
		return nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, refresh); !errors.Is(err, invalidateErr) {
			t.Fatalf("attempt %d error = %v", attempt, err)
		}
	}
	if invalidator.callCount() != 1 || refreshCalls != 0 {
		t.Fatalf("failed invalidation replayed: invalidations=%d refresh=%d", invalidator.callCount(), refreshCalls)
	}
	if got := rounds.current(); got != (identifyObservationRound{}) {
		t.Fatalf("failed invalidation reopened round: %+v", got)
	}
}

func TestIdentifyNetworkChangeCoordinatorDoesNotRepeatRefreshAfterCancellation(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidator := &recordingIdentifyInvalidator{}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	refreshCalls := 0
	if err := coordinator.run(ctx, identifyRefreshModeNetworkChange, func(context.Context) error {
		refreshCalls++
		cancel()
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("post-refresh cancellation = %v", err)
	}
	if err := coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(context.Context) error {
		refreshCalls++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if invalidator.callCount() != 1 || refreshCalls != 1 {
		t.Fatalf("completed phase repeated: invalidations=%d refresh=%d", invalidator.callCount(), refreshCalls)
	}
	if rounds.current().networkRound != 2 {
		t.Fatalf("final round = %+v", rounds.current())
	}
}

func TestIdentifyNetworkChangeCoordinatorCoalescesOverlappingRuns(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidator := &recordingIdentifyInvalidator{}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	refreshStarted := make(chan struct{})
	releaseRefresh := make(chan struct{})
	var refreshOnce sync.Once
	refreshCalls := 0
	refresh := func(ctx context.Context) error {
		refreshCalls++
		refreshOnce.Do(func() { close(refreshStarted) })
		select {
		case <-releaseRefresh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	results := make(chan error, 2)
	go func() { results <- coordinator.run(context.Background(), identifyRefreshModeNetworkChange, refresh) }()
	<-refreshStarted
	go func() { results <- coordinator.run(context.Background(), identifyRefreshModeNetworkChange, refresh) }()
	time.Sleep(20 * time.Millisecond)
	close(releaseRefresh)
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if invalidator.callCount() != 1 || refreshCalls != 1 || rounds.current().networkRound != 2 {
		t.Fatalf("overlap was not coalesced: invalidations=%d refresh=%d round=%+v", invalidator.callCount(), refreshCalls, rounds.current())
	}
}

func TestIdentifyNetworkChangeCoordinatorStopCancelsRunningRefresh(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, &recordingIdentifyInvalidator{}, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	refreshStarted := make(chan struct{})
	runDone := make(chan error, 1)
	go func() {
		runDone <- coordinator.run(context.Background(), identifyRefreshModeNetworkChange, func(ctx context.Context) error {
			close(refreshStarted)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-refreshStarted
	stopCtx, cancelStop := context.WithTimeout(context.Background(), time.Second)
	defer cancelStop()
	if err := coordinator.stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run error = %v", err)
	}
	if got := rounds.current(); got != (identifyObservationRound{}) {
		t.Fatalf("stop left round published: %+v", got)
	}
}

func TestIdentifyNetworkChangeCoordinatorRetriesStopAfterDrainTimeout(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, &recordingIdentifyInvalidator{}, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- rounds.withCurrent(context.Background(), initial, func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
	}()
	<-commitStarted
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 30*time.Millisecond)
	if err := coordinator.stop(stopCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first stop error = %v", err)
	}
	cancelStop()
	close(releaseCommit)
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := coordinator.stop(context.Background()); err != nil {
		t.Fatalf("retry stop = %v", err)
	}
	if got := rounds.current(); got != (identifyObservationRound{}) {
		t.Fatalf("retry stop reopened round: %+v", got)
	}
}

func TestIdentifyNetworkChangeCoordinatorCoalescesOverlappingInvalidationFailure(t *testing.T) {
	rounds, initial := startIdentifyCoordinatorRound(t)
	invalidateErr := errors.New("invalidation failed")
	release := make(chan struct{})
	invalidator := &blockingFailingIdentifyInvalidator{
		started: make(chan struct{}),
		release: release,
		err:     invalidateErr,
	}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, invalidator, initial.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	refreshCalls := 0
	refresh := func(context.Context) error {
		refreshCalls++
		return nil
	}
	results := make(chan error, 2)
	go func() { results <- coordinator.run(context.Background(), identifyRefreshModeNetworkChange, refresh) }()
	<-invalidator.started
	go func() { results <- coordinator.run(context.Background(), identifyRefreshModeNetworkChange, refresh) }()
	time.Sleep(20 * time.Millisecond)
	close(release)
	for i := 0; i < 2; i++ {
		if err := <-results; !errors.Is(err, invalidateErr) {
			t.Fatalf("result %d = %v", i, err)
		}
	}
	if invalidator.callCount() != 1 || refreshCalls != 0 {
		t.Fatalf("failed overlap replayed: invalidations=%d refresh=%d", invalidator.callCount(), refreshCalls)
	}
}

func startIdentifyCoordinatorRound(t *testing.T) (*identifyNetworkRoundState, identifyObservationRound) {
	t.Helper()
	rounds := newIdentifyNetworkRoundState()
	round, err := rounds.start("identify-coordinator-host")
	if err != nil {
		t.Fatal(err)
	}
	return rounds, round
}
