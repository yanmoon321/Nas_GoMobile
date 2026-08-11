package nasapp

import (
	"context"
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
	if dialer.closeCount() != 0 {
		t.Fatalf("first release closed shared peer %d times", dialer.closeCount())
	}
	if err := registry.release(got[1].leaseID); err != nil {
		t.Fatalf("release second lease: %v", err)
	}
	if dialer.closeCount() != 1 {
		t.Fatalf("last release close count = %d, want 1", dialer.closeCount())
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
	calls   int
	started chan struct{}
	unblock chan struct{}
	start   sync.Once
}

func (r *fakeRegistryResolver) resolve(ctx context.Context, target peer.ID) (peer.AddrInfo, error) {
	r.mu.Lock()
	r.calls++
	if r.result.ID != target {
		r.mu.Unlock()
		return peer.AddrInfo{}, errResolvedPeerRecordPeerMismatch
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
			return peer.AddrInfo{}, ctx.Err()
		}
	}
	return r.result, nil
}

func (r *fakeRegistryResolver) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type fakeRegistryDialer struct {
	mu     sync.Mutex
	calls  int
	closes int
}

func (d *fakeRegistryDialer) connect(_ context.Context, _ peer.AddrInfo) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	return nil
}

func (d *fakeRegistryDialer) close(peer.ID) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closes++
	return nil
}

func (d *fakeRegistryDialer) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

func (d *fakeRegistryDialer) closeCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closes
}
