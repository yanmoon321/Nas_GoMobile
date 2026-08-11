package nasapp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestIdentifyHostRuntimeResolvesExistingConnectionAcrossNetworkChange(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)

	now := time.Unix(1_721_000_000, 0)
	runtime, err := newIdentifyHostRuntime(identifyHostRuntimeConfig{
		host:           local,
		hostInstanceID: "runtime-host-" + local.ID().String(),
		tombstones:     newFakePeerRecordTombstoneRepository(),
		now:            func() time.Time { return now },
		identifyTTL:    time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })

	first, err := runtime.resolve(context.Background(), remote.ID())
	if err != nil {
		t.Fatal(err)
	}
	if len(first.dialSet.candidates) == 0 || first.dialSet.candidates[0].source != peerAddressSourceIdentify {
		t.Fatalf("first resolution = %+v", first)
	}
	initialRound := runtime.currentRound()
	refreshCalls := 0
	if err := runtime.networkChange(context.Background(), func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		refreshCalls++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if refreshCalls != 1 {
		t.Fatalf("refresh calls = %d, want 1", refreshCalls)
	}
	if current := runtime.currentRound(); current.hostInstanceID != initialRound.hostInstanceID || current.networkRound != initialRound.networkRound+1 {
		t.Fatalf("round after network change = %+v, before = %+v", current, initialRound)
	}

	second, err := runtime.resolve(context.Background(), remote.ID())
	if err != nil {
		t.Fatal(err)
	}
	if second.cacheHit {
		t.Fatal("post-network-change resolution reused the invalidated Identify cache")
	}
	if local.Network().Connectedness(remote.ID()) == network.NotConnected || len(local.Network().ConnsToPeer(remote.ID())) != 1 {
		t.Fatal("runtime network change modified the existing libp2p connection")
	}
}

func TestIdentifyHostRuntimeCoalescesOverlappingNetworkChange(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	runtime := newIdentifyHostRuntimeForTest(t, local)

	started := make(chan struct{})
	release := make(chan struct{})
	refreshCalls := make(chan struct{}, 2)
	refresh := func(ctx context.Context) error {
		refreshCalls <- struct{}{}
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	results := make(chan error, 2)
	go func() { results <- runtime.networkChange(context.Background(), refresh) }()
	<-started
	go func() { results <- runtime.networkChange(context.Background(), refresh) }()
	time.Sleep(20 * time.Millisecond)
	close(release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got := len(refreshCalls); got != 1 {
		t.Fatalf("overlapping refresh calls = %d, want 1", got)
	}
	if got := runtime.currentRound().networkRound; got != 2 {
		t.Fatalf("network round = %d, want 2", got)
	}
}

func TestIdentifyHostRuntimeCloseIsRetryableAndDoesNotCloseHost(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	runtime := newIdentifyHostRuntimeForTest(t, local)

	sourceResult, err := runtime.source.resolve(context.Background(), remote.ID(), peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- sourceResult.identifyScope.run(context.Background(), func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
	}()
	<-commitStarted

	closeCtx, cancelClose := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelClose()
	if err := runtime.close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first close = %v, want deadline", err)
	}
	if local.ID() == "" || local.Network() == nil {
		t.Fatal("runtime close closed or detached the libp2p Host")
	}
	close(releaseCommit)
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := runtime.close(context.Background()); err != nil {
		t.Fatalf("retry close: %v", err)
	}
	if current := runtime.currentRound(); current != (identifyObservationRound{}) {
		t.Fatalf("round survived close: %+v", current)
	}
	if _, err := runtime.resolve(context.Background(), peer.ID(remote.ID())); !errors.Is(err, errIdentifyNetworkRoundUnavailable) {
		t.Fatalf("resolve after close = %v", err)
	}
	if len(local.Network().ConnsToPeer(remote.ID())) != 1 {
		t.Fatal("runtime close modified Host connections")
	}
}

func TestIdentifyHostRuntimeCloseCancelsNetworkChangeAndCoalescesClosers(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	runtime := newIdentifyHostRuntimeForTest(t, local)

	refreshStarted := make(chan struct{})
	networkResult := make(chan error, 1)
	go func() {
		networkResult <- runtime.networkChange(context.Background(), func(ctx context.Context) error {
			close(refreshStarted)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-refreshStarted
	closeResults := make(chan error, 2)
	go func() { closeResults <- runtime.close(context.Background()) }()
	go func() { closeResults <- runtime.close(context.Background()) }()
	for range 2 {
		if err := <-closeResults; err != nil {
			t.Fatal(err)
		}
	}
	if err := <-networkResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("network change after close = %v", err)
	}
	if local.ID() == "" || local.Network() == nil {
		t.Fatal("concurrent runtime close closed the Host")
	}
}

func TestIdentifyHostRuntimeOwnsRegistryLifecycleWithoutClosingHostConnection(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	runtime := newIdentifyHostRuntimeForTest(t, local)

	lease, err := runtime.acquirePeerConnection(context.Background(), peerConnectionAcquireRequest{
		target: remote.ID(), purpose: peerConnectionPurposeMailbox, requestID: "runtime-mailbox",
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime.registry.mu.Lock()
	state := runtime.registry.peers[remote.ID()]
	var rawTransport peerConnectionTransportLease
	if state != nil {
		rawTransport = state.transport
	}
	transport, ok := rawTransport.(*hostPeerConnectionTransportLease)
	runtime.registry.mu.Unlock()
	if !ok || transport.tag == "" {
		t.Fatalf("runtime Registry transport = %T", rawTransport)
	}
	if !local.ConnManager().IsProtected(remote.ID(), transport.tag) {
		t.Fatal("runtime Registry lease did not protect the shared connection")
	}

	if err := runtime.close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if runtime.registry.hasLease(lease.leaseID) {
		t.Fatal("runtime Close retained Registry lease")
	}
	if local.ConnManager().IsProtected(remote.ID(), transport.tag) {
		t.Fatal("runtime Close retained Registry protection")
	}
	if local.Network().Connectedness(remote.ID()) != network.Connected {
		t.Fatal("runtime Close closed the Host-owned connection")
	}
	if _, err := runtime.acquirePeerConnection(context.Background(), peerConnectionAcquireRequest{
		target: remote.ID(), purpose: peerConnectionPurposeNAS, requestID: "after-runtime-close",
	}); !errors.Is(err, errIdentifyNetworkRoundUnavailable) {
		t.Fatalf("acquire after runtime Close = %v", err)
	}
	if err := runtime.releasePeerConnection(lease.leaseID); err != nil {
		t.Fatalf("late release after runtime Close: %v", err)
	}
}

func newIdentifyHostRuntimeForTest(t *testing.T, local host.Host) *identifyHostRuntime {
	t.Helper()
	runtime, err := newIdentifyHostRuntime(identifyHostRuntimeConfig{
		host:           local,
		hostInstanceID: "runtime-host-" + local.ID().String(),
		tombstones:     newFakePeerRecordTombstoneRepository(),
		now:            time.Now,
		identifyTTL:    time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })
	return runtime
}
