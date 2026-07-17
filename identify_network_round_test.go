package nasapp

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

func TestIdentifyNetworkRoundZeroValueLifecycle(t *testing.T) {
	var state identifyNetworkRoundState
	if got := state.current(); got != (identifyObservationRound{}) {
		t.Fatalf("initial round = %+v", got)
	}
	first, err := state.start("host-a")
	if err != nil || first != (identifyObservationRound{hostInstanceID: "host-a", networkRound: 1}) {
		t.Fatalf("start round = %+v, %v", first, err)
	}
	if duplicate, err := state.start("host-a"); err != nil || duplicate != first {
		t.Fatalf("idempotent start = %+v, %v", duplicate, err)
	}
	if err := state.stop(context.Background(), "host-a"); err != nil {
		t.Fatal(err)
	}
	if got := state.current(); got != (identifyObservationRound{}) {
		t.Fatalf("round after stop = %+v", got)
	}
	if restarted, err := state.start("host-b"); err != nil || restarted.hostInstanceID != "host-b" || restarted.networkRound != 1 {
		t.Fatalf("restart round = %+v, %v", restarted, err)
	}
}

func TestIdentifyNetworkRoundTransitionBlocksNewCommitsAndWaitsForAcceptedCommit(t *testing.T) {
	var state identifyNetworkRoundState
	round, _ := state.start("host-a")
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- state.withCurrent(context.Background(), round, func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
	}()
	<-commitStarted

	transition, err := state.beginTransition(context.Background(), "host-a")
	if err != nil || transition.round.networkRound != 2 {
		t.Fatalf("begin transition = %+v, %v", transition, err)
	}
	if err := state.withCurrent(context.Background(), round, func() error { return nil }); !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("old round commit during transition = %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if err := state.awaitTransition(ctx, transition); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("transition did not wait for commit: %v", err)
	}
	cancel()
	close(releaseCommit)
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := state.awaitTransition(context.Background(), transition); err != nil {
		t.Fatal(err)
	}
	if err := state.finishTransition(transition); err != nil {
		t.Fatal(err)
	}
	if got := state.current(); got != transition.round {
		t.Fatalf("published round = %+v, want %+v", got, transition.round)
	}
}

func TestIdentifyNetworkRoundTransitionHasSingleOwner(t *testing.T) {
	var state identifyNetworkRoundState
	if _, err := state.start("host-a"); err != nil {
		t.Fatal(err)
	}
	owner, err := state.beginTransition(context.Background(), "host-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := state.beginTransition(context.Background(), "host-a"); !errors.Is(err, errIdentifyNetworkTransitionInProgress) {
		t.Fatalf("second transition owner = %v", err)
	}
	if err := state.finishTransition(owner); err != nil {
		t.Fatal(err)
	}
}

func TestIdentifyNetworkRoundStopInvalidatesWaitingTransition(t *testing.T) {
	var state identifyNetworkRoundState
	round, _ := state.start("host-a")
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan struct{})
	go func() {
		_ = state.withCurrent(context.Background(), round, func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
		close(commitDone)
	}()
	<-commitStarted

	transition, err := state.beginTransition(context.Background(), "host-a")
	if err != nil {
		t.Fatalf("begin transition = %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if err := state.awaitTransition(ctx, transition); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("transition wait = %v", err)
	}
	cancel()
	stopped, stopCancel := context.WithCancel(context.Background())
	stopCancel()
	if err := state.stop(stopped, "host-a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled stop = %v", err)
	}
	if got := state.current(); got != (identifyObservationRound{}) {
		t.Fatalf("cancelled stop retained round: %+v", got)
	}
	close(releaseCommit)
	<-commitDone
	if err := state.awaitTransition(context.Background(), transition); !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("stopped transition resumed = %v", err)
	}
	if err := state.stop(context.Background(), "host-a"); err != nil {
		t.Fatalf("resume stop = %v", err)
	}
	if _, err := state.start("host-b"); err != nil {
		t.Fatalf("restart after stop = %v", err)
	}
}

func TestIdentifyNetworkRoundCommitPanicCannotLeakLifecycle(t *testing.T) {
	var state identifyNetworkRoundState
	round, _ := state.start("host-a")
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("commit did not panic")
			}
		}()
		_ = state.withCurrent(context.Background(), round, func() error {
			panic("commit panic")
		})
	}()
	transition, err := state.beginTransition(context.Background(), "host-a")
	if err != nil {
		t.Fatalf("panic leaked active commit: %v", err)
	}
	if err := state.finishTransition(transition); err != nil {
		t.Fatal(err)
	}
}

func TestIdentifyNetworkRoundWaitsForAllAcceptedCommits(t *testing.T) {
	var state identifyNetworkRoundState
	round, _ := state.start("host-a")
	releases := []chan struct{}{make(chan struct{}), make(chan struct{})}
	started := make(chan struct{}, len(releases))
	done := make(chan struct{}, len(releases))
	for _, release := range releases {
		release := release
		go func() {
			_ = state.withCurrent(context.Background(), round, func() error {
				started <- struct{}{}
				<-release
				return nil
			})
			done <- struct{}{}
		}()
	}
	for range releases {
		<-started
	}
	transition, err := state.beginTransition(context.Background(), "host-a")
	if err != nil {
		t.Fatal(err)
	}
	close(releases[0])
	<-done
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if err := state.awaitTransition(ctx, transition); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("one remaining commit did not keep transition closed: %v", err)
	}
	cancel()
	close(releases[1])
	<-done
	if err := state.awaitTransition(context.Background(), transition); err != nil {
		t.Fatal(err)
	}
	if err := state.finishTransition(transition); err != nil {
		t.Fatal(err)
	}
}

func TestIdentifyNetworkRoundStopMismatchInvalidatesToken(t *testing.T) {
	var state identifyNetworkRoundState
	if _, err := state.start("host-a"); err != nil {
		t.Fatal(err)
	}
	if err := state.stop(context.Background(), "host-b"); !errors.Is(err, errIdentifyNetworkRoundHostMismatch) {
		t.Fatalf("wrong host stop = %v", err)
	}
	if got := state.current(); got != (identifyObservationRound{}) {
		t.Fatalf("mismatched stop retained token: %+v", got)
	}
	if _, err := state.start("host-c"); err != nil {
		t.Fatalf("restart after mismatched stop = %v", err)
	}
}

func TestIdentifyNetworkRoundRechecksContextUnderLock(t *testing.T) {
	var state identifyNetworkRoundState
	round, _ := state.start("host-a")
	var committed atomic.Bool
	if err := state.withCurrent(&cancelOnSecondErrContext{}, round, func() error {
		committed.Store(true)
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("commit after lock cancellation = %v", err)
	}
	if committed.Load() {
		t.Fatal("cancelled commit callback ran")
	}
	if _, err := state.beginTransition(&cancelOnSecondErrContext{}, "host-a"); !errors.Is(err, context.Canceled) {
		t.Fatalf("transition after lock cancellation = %v", err)
	}
	if got := state.current(); got != round {
		t.Fatalf("cancelled transition mutated round: %+v", got)
	}
}

func TestIdentifyNetworkRoundOverflowFailsClosed(t *testing.T) {
	var state identifyNetworkRoundState
	_, _ = state.start("host-a")
	state.mu.Lock()
	state.round.networkRound = math.MaxUint64
	state.transitionID = 7
	old := identifyNetworkTransition{round: state.round, id: state.transitionID}
	state.mu.Unlock()
	if _, err := state.beginTransition(context.Background(), "host-a"); !errors.Is(err, errIdentifyNetworkRoundOverflow) {
		t.Fatalf("round overflow = %v", err)
	}
	if got := state.current(); got != (identifyObservationRound{}) {
		t.Fatalf("overflow left round open: %+v", got)
	}
	if err := state.awaitTransition(context.Background(), old); !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("overflow revived old await token: %v", err)
	}
	if err := state.finishTransition(old); !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("overflow revived old finish token: %v", err)
	}
	if err := state.stop(context.Background(), "host-a"); err != nil {
		t.Fatalf("stop after overflow = %v", err)
	}
	if _, err := state.start("host-b"); !errors.Is(err, errIdentifyNetworkRoundUnavailable) {
		t.Fatalf("stop reopened poisoned state: %v", err)
	}
	if got := state.current(); got != (identifyObservationRound{}) {
		t.Fatalf("poisoned state published round: %+v", got)
	}
	if err := state.withCurrent(context.Background(), old.round, func() error { return nil }); err == nil {
		t.Fatal("poisoned state accepted old commit")
	}
}

func TestIdentifyNetworkRoundStopSaturatesTransitionIDAndRejectsOldToken(t *testing.T) {
	var state identifyNetworkRoundState
	round, _ := state.start("host-a")
	state.mu.Lock()
	state.transitionID = math.MaxUint64
	old := identifyNetworkTransition{round: round, id: state.transitionID}
	state.mu.Unlock()
	if err := state.stop(context.Background(), "host-a"); err != nil {
		t.Fatal(err)
	}
	state.mu.Lock()
	gotID := state.transitionID
	state.mu.Unlock()
	if gotID != math.MaxUint64 {
		t.Fatalf("stop wrapped transition id: %d", gotID)
	}
	if err := state.awaitTransition(context.Background(), old); !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("stop revived old await token: %v", err)
	}
	if err := state.finishTransition(old); !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("stop revived old finish token: %v", err)
	}
}

type cancelOnSecondErrContext struct {
	calls atomic.Int32
}

func (c *cancelOnSecondErrContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *cancelOnSecondErrContext) Done() <-chan struct{}       { return nil }
func (c *cancelOnSecondErrContext) Value(any) any               { return nil }
func (c *cancelOnSecondErrContext) Err() error {
	if c.calls.Add(1) >= 2 {
		return context.Canceled
	}
	return nil
}
