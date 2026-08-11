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
