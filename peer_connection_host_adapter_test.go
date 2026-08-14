package nasapp

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestPeerConnectionRegistryHostAdapterSharesProtectionAcrossPurposes(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Now().UTC()
	manager := &recordingConnectionManager{}
	host := &recordingPeerConnectionHost{manager: manager}
	dialer, err := newHostPeerConnectionDialer(host)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{dialSet: resolvedDialSet{
			peerID: target,
			candidates: []resolvedDialCandidate{{
				addr:      ma.StringCast("/ip4/192.0.2.10/tcp/4001"),
				source:    peerAddressSourceDirectory,
				expiresAt: now.Add(time.Minute),
			}},
		}},
		dialer: dialer,
		now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	nasLease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "nas",
	})
	if err != nil {
		t.Fatal(err)
	}
	mailboxLease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeMailbox, requestID: "mailbox",
	})
	if err != nil {
		t.Fatal(err)
	}
	if host.connectCalls != 1 {
		t.Fatalf("Host.Connect calls = %d, want 1", host.connectCalls)
	}
	if err := registry.release(nasLease.leaseID); err != nil {
		t.Fatal(err)
	}
	_, _, unprotects := manager.snapshot()
	if unprotects != 0 {
		t.Fatalf("first purpose release removed shared protection %d times", unprotects)
	}
	if err := registry.release(mailboxLease.leaseID); err != nil {
		t.Fatal(err)
	}
	_, protects, unprotects := manager.snapshot()
	if protects != 1 || unprotects != 1 {
		t.Fatalf("final protection counts = protect %d, unprotect %d", protects, unprotects)
	}
}

func TestHostPeerConnectionDialerRealHostsDoNotPersistEphemeralCandidateOrCloseConnection(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	stale := ma.StringCast("/ip4/192.0.2.123/tcp/9")
	candidates := []resolvedDialCandidate{{addr: stale, source: peerAddressSourceDirectory}}
	for _, addr := range remote.Addrs() {
		candidates = append(candidates, resolvedDialCandidate{addr: addr, source: peerAddressSourceDirectory})
	}
	dialer, err := newHostPeerConnectionDialer(local)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lease, err := dialer.connect(ctx, resolvedDialSet{peerID: remote.ID(), candidates: candidates})
	if err != nil {
		t.Fatal(err)
	}
	transportLease, ok := lease.(*hostPeerConnectionTransportLease)
	if !ok {
		t.Fatalf("transport lease type = %T", lease)
	}
	if !local.ConnManager().IsProtected(remote.ID(), transportLease.tag) {
		t.Fatal("successful Registry transport is not protected")
	}
	for _, stored := range local.Peerstore().Addrs(remote.ID()) {
		if stored.Equal(stale) {
			t.Fatalf("ephemeral stale candidate persisted in peerstore: %s", stored)
		}
	}
	if err := lease.release(); err != nil {
		t.Fatal(err)
	}
	if local.ConnManager().IsProtected(remote.ID(), transportLease.tag) {
		t.Fatal("released Registry protection remains active")
	}
	if local.Network().Connectedness(remote.ID()) != network.Connected {
		t.Fatal("releasing Registry protection closed the Host-owned connection")
	}
}

func TestHostPeerConnectionDialerUsesEphemeralAddressesAndProtectionOnly(t *testing.T) {
	target := newTestPeerID(t)
	manager := &recordingConnectionManager{}
	host := &recordingPeerConnectionHost{manager: manager}
	dialer, err := newHostPeerConnectionDialer(host)
	if err != nil {
		t.Fatal(err)
	}
	dialSet := resolvedDialSet{peerID: target, candidates: []resolvedDialCandidate{
		{addr: ma.StringCast("/ip4/192.0.2.10/tcp/4001"), source: peerAddressSourceDirectory},
		{addr: ma.StringCast("/ip4/192.0.2.11/udp/4001/quic-v1"), source: peerAddressSourceDHT},
	}}

	lease, err := dialer.connect(context.Background(), dialSet)
	if err != nil {
		t.Fatal(err)
	}
	if host.info.ID != target || len(host.info.Addrs) != 0 {
		t.Fatalf("Connect AddrInfo = %+v, want target ID without persistent addresses", host.info)
	}
	if got := host.ephemeralAddrs; len(got) != 2 || got[0].String() != dialSet.candidates[0].addr.String() || got[1].String() != dialSet.candidates[1].addr.String() {
		t.Fatalf("ephemeral addresses = %v", got)
	}
	tag, protects, unprotects := manager.snapshot()
	if tag == "" || protects != 1 || unprotects != 0 {
		t.Fatalf("protection before release = tag %q, protect %d, unprotect %d", tag, protects, unprotects)
	}
	if err := lease.release(); err != nil {
		t.Fatal(err)
	}
	if err := lease.release(); err != nil {
		t.Fatal(err)
	}
	_, protects, unprotects = manager.snapshot()
	if protects != 1 || unprotects != 1 {
		t.Fatalf("idempotent release = protect %d, unprotect %d", protects, unprotects)
	}
}

func TestHostPeerConnectionDialerUnprotectsFailedDial(t *testing.T) {
	wantErr := errors.New("dial failed")
	manager := &recordingConnectionManager{}
	host := &recordingPeerConnectionHost{manager: manager, connectErr: wantErr}
	dialer, err := newHostPeerConnectionDialer(host)
	if err != nil {
		t.Fatal(err)
	}
	_, err = dialer.connect(context.Background(), resolvedDialSet{
		peerID: newTestPeerID(t),
		candidates: []resolvedDialCandidate{{
			addr: ma.StringCast("/ip4/192.0.2.10/tcp/4001"), source: peerAddressSourceDirectory,
		}},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("connect error = %v, want %v", err, wantErr)
	}
	_, protects, unprotects := manager.snapshot()
	if protects != 1 || unprotects != 1 {
		t.Fatalf("failed dial protection = protect %d, unprotect %d", protects, unprotects)
	}
}

func TestHostPeerConnectionDialerUsesUniqueProtectionTags(t *testing.T) {
	target := newTestPeerID(t)
	manager := &recordingConnectionManager{}
	host := &recordingPeerConnectionHost{manager: manager}
	dialer, err := newHostPeerConnectionDialer(host)
	if err != nil {
		t.Fatal(err)
	}
	dialSet := resolvedDialSet{peerID: target, candidates: []resolvedDialCandidate{{
		addr: ma.StringCast("/ip4/192.0.2.10/tcp/4001"), source: peerAddressSourceDirectory,
	}}}
	first, err := dialer.connect(context.Background(), dialSet)
	if err != nil {
		t.Fatal(err)
	}
	firstTag, _, _ := manager.snapshot()
	second, err := dialer.connect(context.Background(), dialSet)
	if err != nil {
		t.Fatal(err)
	}
	secondTag, _, _ := manager.snapshot()
	if firstTag == secondTag {
		t.Fatalf("protection tag reused: %q", firstTag)
	}
	if err := first.release(); err != nil {
		t.Fatal(err)
	}
	if err := second.release(); err != nil {
		t.Fatal(err)
	}
}

func TestPeerConnectionRegistryRedialsWhenPhysicalConnectionClosedOnNewRequest(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)

	candidates := make([]resolvedDialCandidate, 0, len(remote.Addrs()))
	for _, addr := range remote.Addrs() {
		candidates = append(candidates, resolvedDialCandidate{
			addr:      addr,
			source:    peerAddressSourceDirectory,
			expiresAt: time.Now().Add(time.Minute),
		})
	}
	resolver := &fakeRegistryResolver{dialSet: resolvedDialSet{
		peerID:     remote.ID(),
		candidates: candidates,
	}}

	dialer, err := newHostPeerConnectionDialer(local)
	if err != nil {
		t.Fatal(err)
	}

	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   dialer,
		now:      time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	firstLease, err := registry.acquire(ctx, peerConnectionAcquireRequest{
		target:    remote.ID(),
		purpose:   peerConnectionPurposeNAS,
		requestID: "req-1",
	})
	if err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}
	if firstLease.leaseID == "" {
		t.Fatal("first lease ID is empty")
	}
	if local.Network().Connectedness(remote.ID()) != network.Connected {
		t.Fatalf("connectedness after first acquire = %v, want Connected", local.Network().Connectedness(remote.ID()))
	}
	if resolver.callCount() != 1 {
		t.Fatalf("resolver calls after first acquire = %d, want 1", resolver.callCount())
	}

	initialConns := local.Network().ConnsToPeer(remote.ID())
	if len(initialConns) == 0 {
		t.Fatal("no active connections to remote peer after first acquire")
	}

	disconnected := make(chan struct{}, 1)
	notifee := &network.NotifyBundle{
		DisconnectedF: func(net network.Network, c network.Conn) {
			if c.RemotePeer() == remote.ID() && net.Connectedness(remote.ID()) == network.NotConnected {
				select {
				case disconnected <- struct{}{}:
				default:
				}
			}
		},
	}
	local.Network().Notify(notifee)
	t.Cleanup(func() { local.Network().StopNotify(notifee) })

	for _, conn := range initialConns {
		if err := conn.Close(); err != nil {
			t.Fatalf("failed to close conn %v: %v", conn, err)
		}
	}

	if local.Network().Connectedness(remote.ID()) != network.NotConnected {
		select {
		case <-disconnected:
		case <-ctx.Done():
			t.Fatalf("context expired waiting for disconnect: %v", ctx.Err())
		}
	}
	if local.Network().Connectedness(remote.ID()) != network.NotConnected {
		t.Fatalf("connectedness after closing conns = %v, want NotConnected", local.Network().Connectedness(remote.ID()))
	}

	secondLease, err := registry.acquire(ctx, peerConnectionAcquireRequest{
		target:    remote.ID(),
		purpose:   peerConnectionPurposeNAS,
		requestID: "req-2",
	})
	if err != nil {
		t.Fatalf("second acquire failed: %v", err)
	}
	if secondLease.leaseID == "" || secondLease.leaseID == firstLease.leaseID {
		t.Fatalf("second lease ID = %q, first = %q", secondLease.leaseID, firstLease.leaseID)
	}

	if local.Network().Connectedness(remote.ID()) != network.Connected && local.Network().Connectedness(remote.ID()) != network.Limited {
		t.Fatalf("connectedness after second acquire = %v, want Connected or Limited (got fake success without active connection)", local.Network().Connectedness(remote.ID()))
	}
	if resolver.callCount() != 2 {
		t.Fatalf("resolver calls after second acquire = %d, want 2 (stale state.connected fast path was taken without re-resolving/redialing)", resolver.callCount())
	}
	if len(local.Network().ConnsToPeer(remote.ID())) == 0 {
		t.Fatal("no active connections after second acquire (fake success)")
	}
}

func TestHostPeerConnectionDialerRedialReusesSameProtectionTagWithoutAccumulation(t *testing.T) {
	target := newTestPeerID(t)
	manager := &recordingConnectionManager{}
	connectednessState := network.Connected
	host := &recordingPeerConnectionHost{
		manager: manager,
		connectedness: func(p peer.ID) network.Connectedness {
			return connectednessState
		},
	}
	dialer, err := newHostPeerConnectionDialer(host)
	if err != nil {
		t.Fatal(err)
	}
	dialSet := resolvedDialSet{peerID: target, candidates: []resolvedDialCandidate{{
		addr: ma.StringCast("/ip4/192.0.2.10/tcp/4001"), source: peerAddressSourceDirectory,
	}}}
	lease, err := dialer.connect(context.Background(), dialSet)
	if err != nil {
		t.Fatal(err)
	}
	tag1, protects, unprotects := manager.snapshot()
	if protects != 1 || unprotects != 0 {
		t.Fatalf("after initial connect: protects=%d, unprotects=%d", protects, unprotects)
	}

	redialer, ok := lease.(peerConnectionRedialableTransport)
	if !ok {
		t.Fatalf("lease type %T does not implement peerConnectionRedialableTransport", lease)
	}
	if !redialer.isHealthy() {
		t.Fatal("initial transport should be healthy")
	}

	// Change connectedness to NotConnected
	connectednessState = network.NotConnected
	if redialer.isHealthy() {
		t.Fatal("transport should be unhealthy after connectedness change")
	}

	// Redial
	if err := redialer.redial(context.Background(), dialSet); err != nil {
		t.Fatal(err)
	}
	tag2, protects, unprotects := manager.snapshot()
	if tag1 != tag2 {
		t.Fatalf("protection tag changed on redial: %q -> %q", tag1, tag2)
	}
	if protects != 1 || unprotects != 0 {
		t.Fatalf("redial accumulated protection: protects=%d want 1, unprotects=%d want 0", protects, unprotects)
	}

	// Release
	if err := lease.release(); err != nil {
		t.Fatal(err)
	}
	_, protects, unprotects = manager.snapshot()
	if protects != 1 || unprotects != 1 {
		t.Fatalf("final release: protects=%d want 1, unprotects=%d want 1", protects, unprotects)
	}
}

type recordingPeerConnectionHost struct {
	manager        connmgr.ConnManager
	connectErr     error
	connectCalls   int
	info           peer.AddrInfo
	ephemeralAddrs []ma.Multiaddr
	connectedness  func(peer.ID) network.Connectedness
}

func (h *recordingPeerConnectionHost) Connectedness(p peer.ID) network.Connectedness {
	if h.connectedness != nil {
		return h.connectedness(p)
	}
	return network.Connected
}

func (h *recordingPeerConnectionHost) Connect(ctx context.Context, info peer.AddrInfo) error {
	h.connectCalls++
	h.info = info
	h.ephemeralAddrs, _ = network.GetDialPeerAddrs(ctx)
	return h.connectErr
}

func (h *recordingPeerConnectionHost) ConnManager() connmgr.ConnManager {
	return h.manager
}

type recordingConnectionManager struct {
	connmgr.NullConnMgr
	mu         sync.Mutex
	lastTag    string
	protects   int
	unprotects int
}

func (m *recordingConnectionManager) Protect(_ peer.ID, tag string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastTag = tag
	m.protects++
}

func (m *recordingConnectionManager) Unprotect(_ peer.ID, tag string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if tag != m.lastTag && m.protects == 1 {
		panic("unexpected protection tag")
	}
	m.unprotects++
	return false
}

func (m *recordingConnectionManager) snapshot() (string, int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastTag, m.protects, m.unprotects
}
