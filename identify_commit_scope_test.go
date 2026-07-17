package nasapp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

func TestIdentifyCommitScopeRunsOnceInsideCurrentNetworkRoundAndConnection(t *testing.T) {
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	scope, _ := newCurrentIdentifyCommitScopeForTest(t, &rounds, round, newTestPeerID(t), "conn-a")
	commits := 0
	if err := scope.run(context.Background(), func() error { commits++; return nil }); err != nil {
		t.Fatal(err)
	}
	if commits != 1 {
		t.Fatalf("commits=%d", commits)
	}
}

func TestIdentifyCommitScopeRejectsStaleRoundAndReplacedConnection(t *testing.T) {
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	target := newTestPeerID(t)
	scope, connections := newCurrentIdentifyCommitScopeForTest(t, &rounds, round, target, "conn-a")
	staleScope, err := newIdentifyCommitScope(&rounds, round, connections, peerIdentityConnection{target: target, connectionID: "conn-a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := connections.replace(peerIdentityConnection{target: target, connectionID: "conn-b"}); err != nil {
		t.Fatal(err)
	}
	called := false
	if err := scope.run(context.Background(), func() error { called = true; return nil }); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("replaced connection = %v", err)
	}
	if called {
		t.Fatal("commit ran for replaced connection")
	}

	transition, _ := rounds.beginTransition(context.Background(), "host-a")
	if err := rounds.awaitTransition(context.Background(), transition); err != nil {
		t.Fatal(err)
	}
	if err := staleScope.run(context.Background(), func() error { called = true; return nil }); !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("stale round = %v", err)
	}
	if called {
		t.Fatal("commit ran for stale round")
	}
}

func TestIdentifyConnectionReplacementWaitsForActiveCommit(t *testing.T) {
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	target := newTestPeerID(t)
	scope, connections := newCurrentIdentifyCommitScopeForTest(t, &rounds, round, target, "conn-a")
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- scope.run(context.Background(), func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
	}()
	<-commitStarted
	replaceDone := make(chan error, 1)
	go func() {
		replaceDone <- connections.replace(peerIdentityConnection{target: target, connectionID: "conn-b"})
	}()
	select {
	case err := <-replaceDone:
		t.Fatalf("connection replaced during commit: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseCommit)
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := <-replaceDone; err != nil {
		t.Fatal(err)
	}
}

func TestIdentifyCommitScopePanicCannotLeakRoundOrConnection(t *testing.T) {
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	scope, connections := newCurrentIdentifyCommitScopeForTest(t, &rounds, round, newTestPeerID(t), "conn-a")
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("commit did not panic")
			}
		}()
		_ = scope.run(context.Background(), func() error { panic("commit panic") })
	}()
	connections.clear()
	transition, _ := rounds.beginTransition(context.Background(), "host-a")
	if err := rounds.awaitTransition(context.Background(), transition); err != nil {
		t.Fatalf("panic leaked scope locks: %v", err)
	}
}

func TestIdentifyCommitScopeRejectsIncompleteBinding(t *testing.T) {
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	target := newTestPeerID(t)
	connections := &identifyConnectionState{}
	valid := peerIdentityConnection{target: target, connectionID: "conn-a"}
	if _, err := newIdentifyCommitScope(nil, round, connections, valid); err == nil {
		t.Fatal("nil round state accepted")
	}
	if _, err := newIdentifyCommitScope(&rounds, round, nil, valid); err == nil {
		t.Fatal("nil connection state accepted")
	}
	if _, err := newIdentifyCommitScope(&rounds, round, connections, peerIdentityConnection{target: target}); err == nil {
		t.Fatal("empty connection ID accepted")
	}
}

func TestIdentifyCommitScopeRechecksContextAfterWaitingForConnection(t *testing.T) {
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	scope, connections := newCurrentIdentifyCommitScopeForTest(t, &rounds, round, newTestPeerID(t), "conn-a")
	connections.mu.Lock()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	called := false
	go func() {
		result <- scope.run(ctx, func() error { called = true; return nil })
	}()
	waitForIdentifyCommitScopeConsumed(t, scope)
	cancel()
	connections.mu.Unlock()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("scope cancellation before commit = %v", err)
	}
	if called {
		t.Fatal("commit ran after cancellation")
	}
}

func TestIdentifyCommitScopeCannotBeReusedOrCopied(t *testing.T) {
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	scope, _ := newCurrentIdentifyCommitScopeForTest(t, &rounds, round, newTestPeerID(t), "conn-a")
	copyOfScope := scope
	if err := scope.run(context.Background(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	called := false
	if err := copyOfScope.run(context.Background(), func() error { called = true; return nil }); !errors.Is(err, errIdentifyCommitScopeConsumed) {
		t.Fatalf("copied scope reuse = %v", err)
	}
	if called {
		t.Fatal("reused scope executed commit")
	}
}

func newCurrentIdentifyCommitScopeForTest(
	t *testing.T,
	rounds *identifyNetworkRoundState,
	round identifyObservationRound,
	target peer.ID,
	connectionID string,
) (identifyCommitScope, *identifyConnectionState) {
	t.Helper()
	connections := &identifyConnectionState{}
	connection := peerIdentityConnection{target: target, connectionID: connectionID}
	if err := connections.replace(connection); err != nil {
		t.Fatal(err)
	}
	scope, err := newIdentifyCommitScope(rounds, round, connections, connection)
	if err != nil {
		t.Fatal(err)
	}
	return scope, connections
}

func waitForIdentifyCommitScopeConsumed(t *testing.T, scope identifyCommitScope) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if scope.consumed.Load() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("identify scope was not consumed")
}
