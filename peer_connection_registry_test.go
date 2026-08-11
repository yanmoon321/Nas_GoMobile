package nasapp

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestPeerConnectionRegistryReusesOnePeerConnectionAcrossPurposes(t *testing.T) {
	target := newTestPeerID(t)
	resolver := &fakeRegistryResolver{result: peer.AddrInfo{
		ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
	}}
	dialer := &fakeRegistryDialer{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   dialer,
		now:      time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}

	var group sync.WaitGroup
	leases := make(chan peerConnectionLease, 2)
	for _, purpose := range []peerConnectionPurpose{peerConnectionPurposeNAS, peerConnectionPurposeMailbox} {
		group.Add(1)
		go func(purpose peerConnectionPurpose) {
			defer group.Done()
			lease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
				target:    target,
				purpose:   purpose,
				requestID: string(purpose) + "-request",
			})
			if err != nil {
				t.Errorf("acquire %s: %v", purpose, err)
				return
			}
			leases <- lease
		}(purpose)
	}
	group.Wait()
	close(leases)

	got := make([]peerConnectionLease, 0, 2)
	for lease := range leases {
		got = append(got, lease)
	}
	if len(got) != 2 || got[0].leaseID == got[1].leaseID {
		t.Fatalf("leases = %+v, want two unique leases", got)
	}
	if resolver.callCount() != 1 || dialer.callCount() != 1 {
		t.Fatalf("resolver/dialer calls = %d/%d, want 1/1", resolver.callCount(), dialer.callCount())
	}

	if err := registry.release(got[0].leaseID); err != nil {
		t.Fatalf("release first lease: %v", err)
	}
	registry.mu.Lock()
	remaining := registry.peers[target]
	_, retainedRequest := remaining.requests[string(got[0].purpose)+"\x00"+string(got[0].purpose)+"-request"]
	registry.mu.Unlock()
	if retainedRequest {
		t.Fatal("released lease left a stale request-id mapping")
	}
	if dialer.transport.releaseCount() != 0 {
		t.Fatalf("first release retired shared transport %d times", dialer.transport.releaseCount())
	}
	if err := registry.release(got[1].leaseID); err != nil {
		t.Fatalf("release second lease: %v", err)
	}
	if dialer.transport.releaseCount() != 1 {
		t.Fatalf("last release count = %d, want 1", dialer.transport.releaseCount())
	}
}

func TestPeerConnectionRegistryRequestIdempotencyAndLateReleaseCannotFreeNewLease(t *testing.T) {
	target := newTestPeerID(t)
	resolver := &fakeRegistryResolver{result: peer.AddrInfo{ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")}}}
	dialer := &fakeRegistryDialer{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{resolver: resolver, dialer: dialer, now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	request := peerConnectionAcquireRequest{target: target, purpose: peerConnectionPurposeMailbox, requestID: "stable-request"}
	first, err := registry.acquire(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := registry.acquire(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if replay.leaseID != first.leaseID {
		t.Fatalf("replayed lease = %q, want %q", replay.leaseID, first.leaseID)
	}
	if err := registry.release(first.leaseID); err != nil {
		t.Fatal(err)
	}
	second, err := registry.acquire(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if second.leaseID == first.leaseID {
		t.Fatal("reacquire reused a released lease ID")
	}
	if err := registry.release(first.leaseID); err != nil {
		t.Fatalf("late release must be idempotent: %v", err)
	}
	if !registry.hasLease(second.leaseID) {
		t.Fatal("late release removed the later lease")
	}
}

func TestPeerConnectionRegistryCancelledWaiterDoesNotCancelSharedDial(t *testing.T) {
	target := newTestPeerID(t)
	resolver := &fakeRegistryResolver{
		result:  peer.AddrInfo{ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")}},
		started: make(chan struct{}),
		unblock: make(chan struct{}),
	}
	dialer := &fakeRegistryDialer{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{resolver: resolver, dialer: dialer, now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	firstContext, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() {
		_, err := registry.acquire(firstContext, peerConnectionAcquireRequest{target: target, purpose: peerConnectionPurposeMailbox, requestID: "cancelled"})
		firstDone <- err
	}()
	select {
	case <-resolver.started:
	case <-time.After(time.Second):
		t.Fatal("shared resolver did not start")
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{target: target, purpose: peerConnectionPurposeApp, requestID: "survives"})
		secondDone <- err
	}()
	waitForRegistryDialWaiters(t, registry, target, 2)
	cancelFirst()
	if err := <-firstDone; err != context.Canceled {
		t.Fatalf("cancelled acquire error = %v, want context.Canceled", err)
	}
	close(resolver.unblock)
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("remaining waiter acquire: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("remaining waiter was cancelled with the first waiter")
	}
	if resolver.callCount() != 1 || dialer.callCount() != 1 {
		t.Fatalf("resolver/dialer calls = %d/%d, want 1/1", resolver.callCount(), dialer.callCount())
	}
}

func TestPeerConnectionRegistryPreservesResolvedCandidateMetadataForDialer(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Now().UTC()
	resolver := &fakeRegistryResolver{dialSet: resolvedDialSet{
		peerID: target,
		candidates: []resolvedDialCandidate{{
			addr:      ma.StringCast("/ip4/127.0.0.1/tcp/4001"),
			source:    peerAddressSourceDHT,
			expiresAt: now.Add(time.Minute),
		}},
	}}
	dialer := &fakeRegistryDialer{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   dialer,
		now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "metadata",
	}); err != nil {
		t.Fatal(err)
	}
	got, ok := dialer.lastDialSet()
	if !ok || got.peerID != target || len(got.candidates) != 1 {
		t.Fatalf("dialer set = %+v, present=%t", got, ok)
	}
	if got.candidates[0].source != peerAddressSourceDHT || !got.candidates[0].expiresAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("candidate metadata = %+v, want dht and expiry", got.candidates[0])
	}
}

func TestPeerConnectionRegistryDropsExpiredCandidateBeforeDial(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Now().UTC()
	resolver := &fakeRegistryResolver{dialSet: resolvedDialSet{
		peerID: target,
		candidates: []resolvedDialCandidate{
			{addr: ma.StringCast("/ip4/127.0.0.1/tcp/4001"), source: peerAddressSourceDHT, expiresAt: now.Add(-time.Second)},
			{addr: ma.StringCast("/ip4/127.0.0.1/tcp/4002"), source: peerAddressSourceDirectory, expiresAt: now.Add(time.Minute)},
		},
	}}
	dialer := &fakeRegistryDialer{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   dialer,
		now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "expiry",
	}); err != nil {
		t.Fatal(err)
	}
	got, ok := dialer.lastDialSet()
	if !ok || len(got.candidates) != 1 || got.candidates[0].addr.String() != "/ip4/127.0.0.1/tcp/4002" {
		t.Fatalf("dialed candidates = %+v, present=%t", got.candidates, ok)
	}
}

func TestPeerConnectionRegistryReleasesOnlyDialerOwnedTransport(t *testing.T) {
	target := newTestPeerID(t)
	resolver := &fakeRegistryResolver{result: peer.AddrInfo{
		ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
	}}
	dialer := &fakeRegistryDialer{transport: &fakeRegistryTransportLease{}}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{resolver: resolver, dialer: dialer, now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "owned-transport",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.release(lease.leaseID); err != nil {
		t.Fatal(err)
	}
	if dialer.transport.releaseCount() != 1 {
		t.Fatalf("owned transport release count = %d, want 1", dialer.transport.releaseCount())
	}
}

func TestPeerConnectionRegistryReleasesLateSuccessfulTransportAfterLastWaiterCancels(t *testing.T) {
	target := newTestPeerID(t)
	transport := &fakeRegistryTransportLease{}
	dialer := &lateSuccessRegistryDialer{
		started:   make(chan struct{}),
		unblock:   make(chan struct{}),
		transport: transport,
	}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{
			ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
		}},
		dialer: dialer,
		now:    time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := registry.acquire(ctx, peerConnectionAcquireRequest{
			target: target, purpose: peerConnectionPurposeNAS, requestID: "cancel-late-success",
		})
		result <- err
	}()
	select {
	case <-dialer.started:
	case <-time.After(time.Second):
		t.Fatal("Host dial did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("acquire error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled waiter did not return")
	}
	close(dialer.unblock)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if transport.releaseCount() == 1 {
			registry.mu.Lock()
			_, retained := registry.peers[target]
			registry.mu.Unlock()
			if retained {
				t.Fatal("late successful transport released but peer state remains")
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("late successful transport release count = %d, want 1", transport.releaseCount())
}

func TestPeerConnectionRegistryCloseRevokesLeasesAndReleasesSharedTransportOnce(t *testing.T) {
	target := newTestPeerID(t)
	transport := &fakeRegistryTransportLease{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{
			ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
		}},
		dialer: &fixedTransportRegistryDialer{transport: transport},
		now:    time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "nas-close",
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeMailbox, requestID: "mailbox-close",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if registry.hasLease(first.leaseID) || registry.hasLease(second.leaseID) {
		t.Fatal("Registry Close retained revoked logical leases")
	}
	if transport.releaseCount() != 1 {
		t.Fatalf("shared transport release count = %d, want 1", transport.releaseCount())
	}
	if _, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeApp, requestID: "after-close",
	}); !errors.Is(err, errPeerConnectionRegistryClosed) {
		t.Fatalf("acquire after Close = %v", err)
	}
	if err := registry.release(first.leaseID); err != nil {
		t.Fatal(err)
	}
	if err := registry.close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if transport.releaseCount() != 1 {
		t.Fatalf("replayed Close/release retired transport %d times", transport.releaseCount())
	}
}

func TestPeerConnectionRegistryCloseDeadlineRetriesLateSuccessfulDial(t *testing.T) {
	target := newTestPeerID(t)
	transport := &fakeRegistryTransportLease{}
	dialer := &lateSuccessRegistryDialer{
		started:   make(chan struct{}),
		unblock:   make(chan struct{}),
		transport: transport,
	}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{
			ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
		}},
		dialer: dialer,
		now:    time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	acquireResult := make(chan error, 1)
	go func() {
		_, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
			target: target, purpose: peerConnectionPurposeNAS, requestID: "late-close",
		})
		acquireResult <- err
	}()
	select {
	case <-dialer.started:
	case <-time.After(time.Second):
		t.Fatal("Host dial did not start")
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := registry.close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Close = %v, want deadline", err)
	}
	if _, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeMailbox, requestID: "closed-while-retrying",
	}); !errors.Is(err, errPeerConnectionRegistryClosed) {
		t.Fatalf("acquire while Close retry pending = %v", err)
	}
	close(dialer.unblock)
	if err := registry.close(context.Background()); err != nil {
		t.Fatalf("retry Close: %v", err)
	}
	if err := <-acquireResult; !errors.Is(err, errPeerConnectionRegistryClosed) {
		t.Fatalf("inflight acquire after Close = %v", err)
	}
	if transport.releaseCount() != 1 {
		t.Fatalf("late successful transport release count = %d, want 1", transport.releaseCount())
	}
}

func TestPeerConnectionRegistryCloseWaitsForLateTransportReleaseCompletion(t *testing.T) {
	target := newTestPeerID(t)
	transport := &blockingRegistryTransportLease{
		started: make(chan struct{}),
		unblock: make(chan struct{}),
	}
	dialer := &lateSuccessRegistryDialer{
		started:   make(chan struct{}),
		unblock:   make(chan struct{}),
		transport: transport,
	}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{
			ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
		}},
		dialer: dialer,
		now:    time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	acquireResult := make(chan error, 1)
	go func() {
		_, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
			target: target, purpose: peerConnectionPurposeNAS, requestID: "blocked-late-release",
		})
		acquireResult <- err
	}()
	<-dialer.started
	closeResult := make(chan error, 1)
	go func() { closeResult <- registry.close(context.Background()) }()
	deadline := time.Now().Add(time.Second)
	for {
		registry.mu.Lock()
		closing := registry.closed
		registry.mu.Unlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Registry Close did not seal new acquires")
		}
		time.Sleep(time.Millisecond)
	}
	close(dialer.unblock)
	select {
	case <-transport.started:
	case <-time.After(time.Second):
		t.Fatal("late transport release did not start")
	}
	select {
	case err := <-closeResult:
		t.Fatalf("Registry Close returned before transport release completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(transport.unblock)
	if err := <-closeResult; err != nil {
		t.Fatal(err)
	}
	if err := <-acquireResult; !errors.Is(err, errPeerConnectionRegistryClosed) {
		t.Fatalf("inflight acquire after Close = %v", err)
	}
}

func TestPeerConnectionRegistryCloseRetriesTransportReleaseFailure(t *testing.T) {
	target := newTestPeerID(t)
	wantErr := errors.New("release failed")
	transport := &flakyRegistryTransportLease{failures: 1, err: wantErr}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{
			ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
		}},
		dialer: &fixedTransportRegistryDialer{transport: transport},
		now:    time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "release-retry",
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.close(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("first Close = %v, want release failure", err)
	}
	if err := registry.close(context.Background()); err != nil {
		t.Fatalf("retry Close: %v", err)
	}
	if transport.releaseCount() != 2 {
		t.Fatalf("transport release attempts = %d, want 2", transport.releaseCount())
	}
}

func TestPeerConnectionRegistryCompletedDialCannotClaimLeaseAfterClose(t *testing.T) {
	target := newTestPeerID(t)
	transport := &fakeRegistryTransportLease{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{ID: target}},
		dialer:   &fakeRegistryDialer{},
		now:      time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	state := &peerConnectionRegistryPeer{
		connected: true,
		transport: transport,
		leases:    make(map[string]peerConnectionLease),
		requests:  make(map[string]string),
	}
	dial := &peerConnectionRegistryDial{done: make(chan struct{}), waiters: 1}
	close(dial.done)
	registry.mu.Lock()
	registry.closed = true
	registry.peers[target] = state
	registry.mu.Unlock()
	request := peerConnectionAcquireRequest{target: target, purpose: peerConnectionPurposeNAS, requestID: "closed-claim"}
	if _, err := registry.waitForDialAndClaim(context.Background(), target, state, dial, request, "nas\x00closed-claim"); !errors.Is(err, errPeerConnectionRegistryClosed) {
		t.Fatalf("claim after Close = %v", err)
	}
	if registry.hasLease("closed-claim") {
		t.Fatal("closed Registry issued a logical lease")
	}
	if transport.releaseCount() != 1 {
		t.Fatalf("unclaimed completed transport release count = %d, want 1", transport.releaseCount())
	}
}

func TestPeerConnectionRegistryCloseWaitsForClosedWaiterTransportRelease(t *testing.T) {
	target := newTestPeerID(t)
	transport := &blockingRegistryTransportLease{started: make(chan struct{}), unblock: make(chan struct{})}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{ID: target}},
		dialer:   &fakeRegistryDialer{},
		now:      time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	state := &peerConnectionRegistryPeer{
		connected: true,
		transport: transport,
		leases:    make(map[string]peerConnectionLease),
		requests:  make(map[string]string),
	}
	dial := &peerConnectionRegistryDial{done: make(chan struct{}), waiters: 1}
	close(dial.done)
	registry.mu.Lock()
	registry.closed = true
	registry.peers[target] = state
	registry.mu.Unlock()
	claimResult := make(chan error, 1)
	go func() {
		request := peerConnectionAcquireRequest{target: target, purpose: peerConnectionPurposeNAS, requestID: "closed-release"}
		_, err := registry.waitForDialAndClaim(context.Background(), target, state, dial, request, "nas\x00closed-release")
		claimResult <- err
	}()
	<-transport.started
	closeResult := make(chan error, 1)
	go func() { closeResult <- registry.close(context.Background()) }()
	select {
	case err := <-closeResult:
		t.Fatalf("Close returned before closed waiter release completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(transport.unblock)
	if err := <-claimResult; !errors.Is(err, errPeerConnectionRegistryClosed) {
		t.Fatalf("closed waiter result = %v", err)
	}
	if err := <-closeResult; err != nil {
		t.Fatal(err)
	}
}

func TestPeerConnectionRegistryReleaseFailureRetriesWithSameLeaseID(t *testing.T) {
	target := newTestPeerID(t)
	wantErr := errors.New("release failed")
	transport := &flakyRegistryTransportLease{failures: 1, err: wantErr}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{
			ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/4001")},
		}},
		dialer: &fixedTransportRegistryDialer{transport: transport},
		now:    time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "release-same-lease",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.release(lease.leaseID); !errors.Is(err, wantErr) {
		t.Fatalf("first release = %v, want failure", err)
	}
	if registry.hasLease(lease.leaseID) {
		t.Fatal("failed physical release kept logical lease active")
	}
	if err := registry.release(lease.leaseID); err != nil {
		t.Fatalf("same leaseID release retry: %v", err)
	}
	if transport.releaseCount() != 2 {
		t.Fatalf("transport release attempts = %d, want 2", transport.releaseCount())
	}
	if err := registry.release(lease.leaseID); err != nil {
		t.Fatalf("completed release replay: %v", err)
	}
	if transport.releaseCount() != 2 {
		t.Fatalf("completed release replay retried transport %d times", transport.releaseCount())
	}
}

func waitForRegistryDialWaiters(t *testing.T, registry *peerConnectionRegistry, target peer.ID, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		registry.mu.Lock()
		state := registry.peers[target]
		waiters := 0
		if state != nil && state.dialing != nil {
			waiters = state.dialing.waiters
		}
		registry.mu.Unlock()
		if waiters >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("registry dial waiters did not reach %d", want)
}

type fakeRegistryResolver struct {
	mu      sync.Mutex
	result  peer.AddrInfo
	dialSet resolvedDialSet
	calls   int
	started chan struct{}
	unblock chan struct{}
	start   sync.Once
}

func (r *fakeRegistryResolver) resolve(ctx context.Context, target peer.ID) (resolvedDialSet, error) {
	r.mu.Lock()
	r.calls++
	dialSet := r.dialSet
	if dialSet.peerID == "" {
		dialSet = resolvedDialSet{peerID: r.result.ID, candidates: make([]resolvedDialCandidate, 0, len(r.result.Addrs))}
		for _, addr := range r.result.Addrs {
			dialSet.candidates = append(dialSet.candidates, resolvedDialCandidate{
				addr:      addr,
				source:    peerAddressSourceLegacy,
				expiresAt: time.Now().Add(time.Minute),
			})
		}
	}
	if dialSet.peerID != target {
		r.mu.Unlock()
		return resolvedDialSet{}, errResolvedPeerRecordPeerMismatch
	}
	started := r.started
	unblock := r.unblock
	r.mu.Unlock()
	if started != nil {
		r.start.Do(func() { close(started) })
	}
	if unblock != nil {
		select {
		case <-unblock:
		case <-ctx.Done():
			return resolvedDialSet{}, ctx.Err()
		}
	}
	return dialSet, nil
}

func (r *fakeRegistryResolver) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type fakeRegistryDialer struct {
	mu           sync.Mutex
	calls        int
	dialedSet    resolvedDialSet
	hasDialedSet bool
	transport    *fakeRegistryTransportLease
}

type lateSuccessRegistryDialer struct {
	started   chan struct{}
	unblock   chan struct{}
	transport peerConnectionTransportLease
	start     sync.Once
}

type fixedTransportRegistryDialer struct {
	transport peerConnectionTransportLease
}

func (d *fixedTransportRegistryDialer) connect(_ context.Context, _ resolvedDialSet) (peerConnectionTransportLease, error) {
	return d.transport, nil
}

func (d *lateSuccessRegistryDialer) connect(_ context.Context, _ resolvedDialSet) (peerConnectionTransportLease, error) {
	d.start.Do(func() { close(d.started) })
	<-d.unblock
	return d.transport, nil
}

func (d *fakeRegistryDialer) connect(_ context.Context, dialSet resolvedDialSet) (peerConnectionTransportLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	d.dialedSet = cloneRegistryDialSet(dialSet)
	d.hasDialedSet = true
	if d.transport == nil {
		d.transport = &fakeRegistryTransportLease{}
	}
	return d.transport, nil
}

func (d *fakeRegistryDialer) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

func (d *fakeRegistryDialer) lastDialSet() (resolvedDialSet, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.hasDialedSet {
		return resolvedDialSet{}, false
	}
	return cloneRegistryDialSet(d.dialedSet), true
}

type fakeRegistryTransportLease struct {
	mu       sync.Mutex
	releases int
}

type flakyRegistryTransportLease struct {
	mu       sync.Mutex
	releases int
	failures int
	err      error
}

type blockingRegistryTransportLease struct {
	started chan struct{}
	unblock chan struct{}
	once    sync.Once
}

func (l *blockingRegistryTransportLease) release() error {
	l.once.Do(func() { close(l.started) })
	<-l.unblock
	return nil
}

func (l *flakyRegistryTransportLease) release() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.releases++
	if l.failures > 0 {
		l.failures--
		return l.err
	}
	return nil
}

func (l *flakyRegistryTransportLease) releaseCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.releases
}

func (l *fakeRegistryTransportLease) release() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.releases++
	return nil
}

func (l *fakeRegistryTransportLease) releaseCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.releases
}
