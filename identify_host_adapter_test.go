package nasapp

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	circuitclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	circuitrelay "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	ma "github.com/multiformats/go-multiaddr"
)

type identifyAdapterHostWithoutIDService struct {
	host.Host
}

type identifyAdapterLegacyHost struct {
	host.Host
	service identify.IDService
}

func (h *identifyAdapterLegacyHost) IDService() identify.IDService {
	return h.service
}

type identifyAdapterLegacyIDService struct{}

func (*identifyAdapterLegacyIDService) IdentifyConn(network.Conn) {}

func (*identifyAdapterLegacyIDService) IdentifyWait(network.Conn) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (*identifyAdapterLegacyIDService) Start()       {}
func (*identifyAdapterLegacyIDService) Close() error { return nil }

type blockingIdentifyFreshService struct {
	started  chan struct{}
	release  <-chan struct{}
	once     sync.Once
	snapshot identify.FreshIdentifySnapshot
}

type stubbornIdentifyFreshService struct {
	started  chan struct{}
	release  <-chan struct{}
	once     sync.Once
	snapshot identify.FreshIdentifySnapshot
}

type identifyAdapterReplacementConn struct {
	network.Conn
	id string
}

func (c *identifyAdapterReplacementConn) ID() string {
	return c.id
}

func (s *blockingIdentifyFreshService) IdentifyConnFresh(ctx context.Context, _ network.Conn) (identify.FreshIdentifySnapshot, error) {
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
		return s.snapshot, nil
	case <-ctx.Done():
		return identify.FreshIdentifySnapshot{}, ctx.Err()
	}
}

func (s *stubbornIdentifyFreshService) IdentifyConnFresh(context.Context, network.Conn) (identify.FreshIdentifySnapshot, error) {
	s.once.Do(func() { close(s.started) })
	<-s.release
	return s.snapshot, nil
}

func TestHostIdentifyClientResolvesThroughTwoRealHosts(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)

	now := time.Unix(1_720_100_000, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), source)
	resolved, err := resolver.resolve(context.Background(), remote.ID())
	if err != nil {
		t.Fatal(err)
	}
	if resolved.cacheHit || len(resolved.dialSet.candidates) == 0 {
		t.Fatalf("fresh identify resolution = %+v", resolved)
	}
	for _, candidate := range resolved.dialSet.candidates {
		if candidate.source != peerAddressSourceIdentify {
			t.Fatalf("candidate source = %s", candidate.source)
		}
	}
}

func TestHostIdentifyClientKeepsPeerCommitScopesIsolated(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	first := newIdentifyAdapterTestHost(t)
	second := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, first)
	connectIdentifyAdapterTestHosts(t, local, second)

	now := time.Unix(1_720_100_100, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}

	firstResult, err := source.resolve(context.Background(), first.ID(), peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	secondResult, err := source.resolve(context.Background(), second.ID(), peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := firstResult.identifyScope.run(context.Background(), func() error { return nil }); err != nil {
		t.Fatalf("first peer scope was overwritten by second peer: %v", err)
	}
	if err := secondResult.identifyScope.run(context.Background(), func() error { return nil }); err != nil {
		t.Fatalf("second peer scope failed: %v", err)
	}
}

func TestHostIdentifyClientRejectsScopeAfterConnectionDisconnect(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)

	now := time.Unix(1_720_100_200, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}

	result, err := source.resolve(context.Background(), remote.ID(), peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, conn := range local.Network().ConnsToPeer(remote.ID()) {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
	waitForIdentifyAdapterDisconnect(t, local, remote.ID())
	if err := result.identifyScope.run(context.Background(), func() error { return nil }); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("disconnected scope error = %v", err)
	}
}

func TestHostIdentifyClientDoesNotDialMissingPeer(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	missing := newIdentifyAdapterTestHost(t)
	now := time.Unix(1_720_100_300, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if _, err := client.fresh(context.Background(), missing.ID(), rounds.current()); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("missing connection error = %v", err)
	}
	if got := local.Network().ConnsToPeer(missing.ID()); len(got) != 0 {
		t.Fatalf("fresh identify dialed missing peer: %d connections", len(got))
	}
}

func TestHostIdentifyClientRequiresOptionalFreshCapability(t *testing.T) {
	h := newIdentifyAdapterTestHost(t)
	rounds := startIdentifyAdapterTestRound(t, h)
	now := func() time.Time { return time.Unix(1_720_100_400, 0) }

	if _, err := newHostIdentifyFreshSnapshotClient(&identifyAdapterHostWithoutIDService{Host: h}, rounds, now, time.Minute); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("host without IDService error = %v", err)
	}
	legacy := &identifyAdapterLegacyHost{Host: h, service: &identifyAdapterLegacyIDService{}}
	if _, err := newHostIdentifyFreshSnapshotClient(legacy, rounds, now, time.Minute); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("legacy IDService error = %v", err)
	}
}

func TestHostIdentifyClientIsBoundToConstructedHostInstance(t *testing.T) {
	h := newIdentifyAdapterTestHost(t)
	rounds := newIdentifyNetworkRoundState()
	if _, err := newHostIdentifyFreshSnapshotClient(h, rounds, time.Now, time.Minute); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("adapter accepted unpublished host round: %v", err)
	}
	firstRound, err := rounds.start("host-instance-a")
	if err != nil {
		t.Fatal(err)
	}
	client, err := newHostIdentifyFreshSnapshotClient(h, rounds, time.Now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if err := rounds.stop(context.Background(), firstRound.hostInstanceID); err != nil {
		t.Fatal(err)
	}
	if _, err := rounds.start("host-instance-b"); err != nil {
		t.Fatal(err)
	}
	if got := client.currentRound(); got != (identifyObservationRound{}) {
		t.Fatalf("old adapter crossed host instance: %+v", got)
	}
}

func TestHostIdentifyClientRejectsFreshResultAcrossNetworkRound(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	connections := local.Network().ConnsToPeer(remote.ID())
	if len(connections) == 0 {
		t.Fatal("expected connected peer")
	}

	now := time.Unix(1_720_100_500, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	oldRound := rounds.current()
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	release := make(chan struct{})
	started := make(chan struct{})
	client.freshService = &blockingIdentifyFreshService{
		started: started,
		release: release,
		snapshot: identify.FreshIdentifySnapshot{
			PeerID:       remote.ID(),
			ConnectionID: connections[0].ID(),
			ListenAddrs:  remote.Addrs(),
		},
	}

	result := make(chan error, 1)
	go func() {
		_, freshErr := client.fresh(context.Background(), remote.ID(), oldRound)
		result <- freshErr
	}()
	<-started
	transition, err := rounds.beginTransition(context.Background(), oldRound.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	if err := rounds.awaitTransition(context.Background(), transition); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-result; !errors.Is(err, errPeerResolverSourceUnavailable) && !errors.Is(err, errIdentifyNetworkRoundStale) {
		t.Fatalf("stale fresh error = %v", err)
	}
	if _, err := client.commitScope(remote.ID(), connections[0].ID(), oldRound); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("stale fresh created scope: %v", err)
	}
	if err := rounds.finishTransition(transition); err != nil {
		t.Fatal(err)
	}
}

func TestHostIdentifyClientRejectsOldConnectionSlotForNewRound(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, time.Now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	oldRound := rounds.current()
	snapshot, err := client.fresh(context.Background(), remote.ID(), oldRound)
	if err != nil {
		t.Fatal(err)
	}
	transition, err := rounds.beginTransition(context.Background(), oldRound.hostInstanceID)
	if err != nil {
		t.Fatal(err)
	}
	if err := rounds.awaitTransition(context.Background(), transition); err != nil {
		t.Fatal(err)
	}
	if err := rounds.finishTransition(transition); err != nil {
		t.Fatal(err)
	}
	if _, err := client.commitScope(remote.ID(), snapshot.connectionID, rounds.current()); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("old connection slot created new-round scope: %v", err)
	}
}

func TestHostIdentifyClientCloseCancelsInflightFresh(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	connections := local.Network().ConnsToPeer(remote.ID())
	if len(connections) == 0 {
		t.Fatal("expected connected peer")
	}

	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, time.Now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	started := make(chan struct{})
	client.freshService = &blockingIdentifyFreshService{
		started: started,
		release: release,
		snapshot: identify.FreshIdentifySnapshot{
			PeerID:       remote.ID(),
			ConnectionID: connections[0].ID(),
			ListenAddrs:  remote.Addrs(),
		},
	}
	result := make(chan error, 1)
	go func() {
		_, freshErr := client.fresh(context.Background(), remote.ID(), rounds.current())
		result <- freshErr
	}()
	<-started
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) && !errors.Is(err, errPeerResolverSourceUnavailable) {
			t.Fatalf("close cancellation error = %v", err)
		}
	case <-time.After(250 * time.Millisecond):
		close(release)
		<-result
		t.Fatal("adapter Close left fresh Identify running")
	}
}

func TestHostIdentifyClientCloseContextCanResumeAfterDeadline(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	connections := local.Network().ConnsToPeer(remote.ID())
	if len(connections) == 0 {
		t.Fatal("expected connected peer")
	}

	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, time.Now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	started := make(chan struct{})
	client.freshService = &stubbornIdentifyFreshService{
		started: started,
		release: release,
		snapshot: identify.FreshIdentifySnapshot{
			PeerID:       remote.ID(),
			ConnectionID: connections[0].ID(),
			ListenAddrs:  remote.Addrs(),
		},
	}
	result := make(chan error, 1)
	go func() {
		_, freshErr := client.fresh(context.Background(), remote.ID(), rounds.current())
		result <- freshErr
	}()
	<-started
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelClose()
	if err := client.CloseContext(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first close = %v, want deadline", err)
	}
	close(release)
	if err := <-result; !errors.Is(err, context.Canceled) && !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("fresh result after close = %v", err)
	}
	if err := client.CloseContext(context.Background()); err != nil {
		t.Fatalf("retry close: %v", err)
	}
}

func TestHostIdentifyClientFreshIsSideEffectFree(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	connections := local.Network().ConnsToPeer(remote.ID())
	if len(connections) == 0 {
		t.Fatal("expected connected peer")
	}
	provider := local.(hostIDServiceProvider)
	select {
	case <-provider.IDService().IdentifyWait(connections[0]):
	case <-time.After(5 * time.Second):
		t.Fatal("initial Identify did not complete")
	}

	previousAddrs := local.Peerstore().Addrs(remote.ID())
	previousProtocols, err := local.Peerstore().GetProtocols(remote.ID())
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(previousProtocols)
	previousVersion, err := local.Peerstore().Get(remote.ID(), "ProtocolVersion")
	if err != nil {
		t.Fatal(err)
	}
	events, err := local.EventBus().Subscribe([]any{
		new(event.EvtPeerIdentificationCompleted),
		new(event.EvtPeerProtocolsUpdated),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = events.Close() })

	now := time.Unix(1_720_100_600, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	snapshot, err := client.fresh(context.Background(), remote.ID(), rounds.current())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(previousAddrs, local.Peerstore().Addrs(remote.ID())) {
		t.Fatal("fresh Identify mutated peerstore addresses")
	}
	protocols, err := local.Peerstore().GetProtocols(remote.ID())
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(protocols)
	if !reflect.DeepEqual(previousProtocols, protocols) {
		t.Fatal("fresh Identify mutated peerstore protocols")
	}
	version, err := local.Peerstore().Get(remote.ID(), "ProtocolVersion")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(previousVersion, version) {
		t.Fatal("fresh Identify mutated peerstore metadata")
	}
	for _, addr := range snapshot.addrs {
		if addr.Equal(connections[0].LocalMultiaddr()) {
			t.Fatalf("local observed address entered target record: %s", addr)
		}
	}
	select {
	case received := <-events.Out():
		t.Fatalf("fresh Identify emitted event: %T", received)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestHostIdentifyClientReplacesExactConnectionStateAndIgnoresLateDisconnect(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	now := time.Unix(1_720_100_700, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	oldResult, err := source.resolve(context.Background(), remote.ID(), peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	connections := local.Network().ConnsToPeer(remote.ID())
	if len(connections) == 0 {
		t.Fatal("expected connected peer")
	}
	client.mu.Lock()
	oldState := client.slots[remote.ID()].state
	client.mu.Unlock()
	replacement := &identifyAdapterReplacementConn{Conn: connections[0], id: connections[0].ID() + "-replacement"}
	replacementBinding := peerIdentityConnection{target: remote.ID(), connectionID: replacement.ID()}
	if err := client.bindConnection(replacement, replacementBinding, rounds.current()); err != nil {
		t.Fatal(err)
	}
	client.mu.Lock()
	newState := client.slots[remote.ID()].state
	client.mu.Unlock()
	if newState == oldState {
		t.Fatal("replacement connection reused old connection state")
	}
	if err := oldResult.identifyScope.run(context.Background(), func() error { return nil }); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("old connection scope survived replacement: %v", err)
	}
	client.retireConnection(connections[0])
	newScope, err := client.commitScope(remote.ID(), replacement.ID(), rounds.current())
	if err != nil {
		t.Fatalf("late old disconnect cleared replacement: %v", err)
	}
	if err := newScope.run(context.Background(), func() error { return nil }); err != nil {
		t.Fatalf("replacement scope failed: %v", err)
	}
}

func TestHostIdentifyClientFallsBackFromClosedDirectToRealRelayConnection(t *testing.T) {
	relayHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = relayHost.Close() })
	relayService, err := circuitrelay.New(relayHost)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = relayService.Close() })
	newRelayCapableHost := func() host.Host {
		h, createErr := libp2p.New(
			libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
			libp2p.EnableRelay(),
			libp2p.ResourceManager(&network.NullResourceManager{}),
		)
		if createErr != nil {
			t.Fatal(createErr)
		}
		t.Cleanup(func() { _ = h.Close() })
		return h
	}
	local := newRelayCapableHost()
	remote := newRelayCapableHost()
	relayInfo := peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()}
	connectCtx, cancelConnect := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelConnect()
	if err := local.Connect(connectCtx, relayInfo); err != nil {
		t.Fatal(err)
	}
	if err := remote.Connect(connectCtx, relayInfo); err != nil {
		t.Fatal(err)
	}
	if _, err := circuitclient.Reserve(connectCtx, remote, relayInfo); err != nil {
		t.Fatal(err)
	}
	relayRoute := ma.StringCast("/p2p/" + relayHost.ID().String() + "/p2p-circuit/p2p/" + remote.ID().String())
	if err := local.Connect(connectCtx, peer.AddrInfo{ID: remote.ID(), Addrs: []ma.Multiaddr{relayRoute}}); err != nil {
		t.Fatal(err)
	}
	directCtx := network.WithForceDirectDial(connectCtx, "identify adapter exact connection test")
	if err := local.Connect(directCtx, peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}); err != nil {
		t.Fatal(err)
	}
	connections := local.Network().ConnsToPeer(remote.ID())
	if len(connections) != 2 {
		t.Fatalf("target connections = %d, want direct plus relay", len(connections))
	}

	now := time.Unix(1_720_100_800, 0)
	rounds := startIdentifyAdapterTestRound(t, local)
	client, err := newHostIdentifyFreshSnapshotClient(local, rounds, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	firstResult, err := source.resolve(context.Background(), remote.ID(), peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	client.mu.Lock()
	selected := client.slots[remote.ID()].conn
	client.mu.Unlock()
	if selected.Stat().Limited {
		t.Fatal("adapter did not prefer healthy direct connection")
	}
	if err := selected.Close(); err != nil {
		t.Fatal(err)
	}
	waitForIdentifyAdapterConnectionCount(t, local, remote.ID(), 1)
	remaining := local.Network().ConnsToPeer(remote.ID())
	if len(remaining) != 1 || !remaining[0].Stat().Limited {
		t.Fatalf("remaining connection is not relay: %+v", remaining)
	}
	if err := firstResult.identifyScope.run(context.Background(), func() error { return nil }); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("closed direct scope remained valid while relay survived: %v", err)
	}
	secondResult, err := source.resolve(context.Background(), remote.ID(), peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := secondResult.identifyScope.run(context.Background(), func() error { return nil }); err != nil {
		t.Fatalf("relay fresh scope failed: %v", err)
	}
	if got := len(local.Network().ConnsToPeer(remote.ID())); got != 1 {
		t.Fatalf("fresh adapter changed relay connection count: %d", got)
	}
}

func newIdentifyAdapterTestHost(t *testing.T) host.Host {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func connectIdentifyAdapterTestHosts(t *testing.T, local host.Host, remote host.Host) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := local.Connect(ctx, peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}); err != nil {
		t.Fatal(err)
	}
}

func startIdentifyAdapterTestRound(t *testing.T, h host.Host) *identifyNetworkRoundState {
	t.Helper()
	rounds := newIdentifyNetworkRoundState()
	if _, err := rounds.start("test-host-" + h.ID().String()); err != nil {
		t.Fatal(err)
	}
	return rounds
}

func waitForIdentifyAdapterDisconnect(t *testing.T, h host.Host, target peer.ID) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.Network().ConnsToPeer(target)) == 0 {
			time.Sleep(20 * time.Millisecond)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("connection to %s did not close", target)
}

func waitForIdentifyAdapterConnectionCount(t *testing.T, h host.Host, target peer.ID, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.Network().ConnsToPeer(target)) == want {
			time.Sleep(20 * time.Millisecond)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("connection count to %s = %d, want %d", target, len(h.Network().ConnsToPeer(target)), want)
}
