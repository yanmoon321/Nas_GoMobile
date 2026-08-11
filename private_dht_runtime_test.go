package nasapp

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

type privateDHTScriptedConnectHost struct {
	host.Host
	connect func(context.Context, peer.AddrInfo) error
}

func (h *privateDHTScriptedConnectHost) Connect(ctx context.Context, candidate peer.AddrInfo) error {
	return h.connect(ctx, candidate)
}

func TestPrivateDHTProviderKeyMatchesFrozenContract(t *testing.T) {
	target, err := peer.Decode("QmNzongizPKm6yo1R6riwG4tVEsZmZD6hKriBvAMKHMHcs")
	if err != nil {
		t.Fatal(err)
	}
	key, err := privateDHTProviderKey(target)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := key.String(), "bafkreidtkssiuch66jdkyz3uf2z2poxz7r5mhueb4eqdjhdj7m7rzem25i"; got != want {
		t.Fatalf("provider key = %s, want %s", got, want)
	}
}

func TestPrivateDHTRuntimeFindsSelfPublishedTargetThroughBootstrap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	if err := bootstrapDHT.Bootstrap(ctx); err != nil {
		t.Fatal(err)
	}
	bootstrapInfo := privateDHTRuntimeTestAddrInfo(bootstrap)

	target := newPrivateDHTRuntimeTestHost(t)
	targetRuntime, err := newPrivateDHTClientRuntime(ctx, target, []peer.AddrInfo{bootstrapInfo}, "target-host", "target-infra")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = targetRuntime.close(context.Background()) })
	if err := targetRuntime.waitPublished(ctx); err != nil {
		t.Fatalf("automatic target publication: %v", err)
	}

	client := newPrivateDHTRuntimeTestHost(t)
	runtime, err := newPrivateDHTClientRuntime(ctx, client, []peer.AddrInfo{bootstrapInfo}, "client-host", "client-infra")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })
	if err := runtime.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	batch, err := runtime.findProviders(ctx, target.ID())
	if err != nil {
		t.Fatal(err)
	}
	if !batch.complete || len(batch.providers) != 1 || batch.providers[0].ID != target.ID() || len(batch.providers[0].Addrs) == 0 {
		t.Fatalf("provider batch = %+v", batch)
	}
}

func TestIdentifyHostRuntimeUsesDHTAfterIdentifyMiss(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	target := newIdentifyAdapterTestHost(t)
	finder := &privateDHTRuntimeTestFinder{target: target.ID(), addrs: target.Addrs()}
	runtime, err := newIdentifyHostRuntime(identifyHostRuntimeConfig{
		host:           local,
		hostInstanceID: "dht-runtime-" + local.ID().String(),
		tombstones:     newFakePeerRecordTombstoneRepository(),
		now:            time.Now,
		identifyTTL:    time.Minute,
		dhtFinder:      finder,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })

	resolution, err := runtime.resolve(context.Background(), target.ID())
	if err != nil {
		t.Fatal(err)
	}
	if finder.calls != 1 {
		t.Fatalf("DHT finder calls = %d, want 1", finder.calls)
	}
	if len(resolution.dialSet.candidates) == 0 || resolution.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("resolution = %+v", resolution)
	}
}

func TestStartHostOwnsPrivateDHTForConfiguredBootstrapPool(t *testing.T) {
	bootstrap := newPeerInfrastructureTestRelay(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })

	addresses := privateDHTRuntimeTestP2PAddresses(t, bootstrap)
	payload, err := json.Marshal(addresses)
	if err != nil {
		t.Fatal(err)
	}
	node := NewMobileNode()
	t.Cleanup(func() { _ = node.DisposeWithResult() })
	if err := node.ConfigurePeerResolverStorePath(t.TempDir() + "/peer-tombstones.json"); err != nil {
		t.Fatal(err)
	}
	if err := node.ConfigurePeerInfrastructure(string(payload), string(payload), 1); err != nil {
		t.Fatal(err)
	}
	result, err := node.StartHost(nil)
	if err != nil {
		t.Fatal(err)
	}
	node.mu.RLock()
	runtime := node.privateDHTRuntime
	identifyRuntime := node.identifyRuntime
	hostID := node.h.ID().String()
	node.mu.RUnlock()
	if runtime == nil || identifyRuntime == nil {
		t.Fatalf("private DHT/runtime not published: dht=%p identify=%p", runtime, identifyRuntime)
	}
	if result.HostInstanceID == "" || result.PeerID != hostID {
		t.Fatalf("StartHost result = %+v host=%s", result, hostID)
	}
	if err := runtime.waitPublished(ctx); err != nil {
		t.Fatalf("production runtime did not publish the Host: %v", err)
	}
	foundDHT := false
	for _, source := range identifyRuntime.resolver.sources {
		if source.addressSource() == peerAddressSourceDHT {
			foundDHT = true
		}
	}
	if !foundDHT {
		t.Fatal("production resolver has no DHT source")
	}
	if err := node.StopWithResult(); err != nil {
		t.Fatal(err)
	}
	if bootstrap.ID().String() == "" {
		t.Fatal("stopping MobileNode closed the bootstrap Host")
	}
}

func TestStartHostRejectsReuseWithClosedPrivateDHTRuntime(t *testing.T) {
	bootstrap := newPeerInfrastructureTestRelay(t)
	addresses := privateDHTRuntimeTestP2PAddresses(t, bootstrap)
	payload, err := json.Marshal(addresses)
	if err != nil {
		t.Fatal(err)
	}
	node := NewMobileNode()
	t.Cleanup(func() { _ = node.DisposeWithResult() })
	if err := node.ConfigurePeerResolverStorePath(t.TempDir() + "/peer-tombstones.json"); err != nil {
		t.Fatal(err)
	}
	if err := node.ConfigurePeerInfrastructure(string(payload), string(payload), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := node.StartHost(nil); err != nil {
		t.Fatal(err)
	}
	node.mu.RLock()
	runtime := node.privateDHTRuntime
	node.mu.RUnlock()
	if runtime == nil {
		t.Fatal("production private DHT runtime was not published")
	}
	if err := runtime.close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := node.StartHost(nil); err == nil {
		t.Fatal("StartHost reused a Host whose private DHT runtime was closed")
	}
}

func TestStartHostRequiresResolverStoreForConfiguredBootstrapPool(t *testing.T) {
	bootstrap := newPeerInfrastructureTestRelay(t)
	addresses := privateDHTRuntimeTestP2PAddresses(t, bootstrap)
	payload, err := json.Marshal(addresses)
	if err != nil {
		t.Fatal(err)
	}
	node := NewMobileNode()
	if err := node.ConfigurePeerInfrastructure(string(payload), string(payload), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := node.StartHost(nil); err == nil {
		t.Fatal("StartHost accepted BootstrapPool without a production PeerResolver store")
	} else if !strings.Contains(err.Error(), "BootstrapPool requires a configured PeerResolver store") {
		t.Fatalf("StartHost error = %v, want stable resolver-store rejection", err)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.h != nil || node.privateDHTRuntime != nil || node.hostInstanceID != "" {
		t.Fatal("failed StartHost published a partial Host or private DHT runtime")
	}
}

func TestPrivateDHTRuntimeIdentityMustMatchPublishedHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	client := newPrivateDHTRuntimeTestHost(t)
	runtime, err := newPrivateDHTClientRuntime(ctx, client, []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "host-a", "infra-a")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })
	if !runtime.matches(client, "host-a", "infra-a") {
		t.Fatal("runtime rejected its owning Host identity")
	}
	if runtime.matches(client, "host-b", "infra-a") || runtime.matches(client, "host-a", "infra-b") ||
		runtime.matches(bootstrap, "host-a", "infra-a") {
		t.Fatal("runtime accepted a mismatched Host identity or infrastructure fingerprint")
	}
}

func TestPrivateDHTAddressEventTriggersDebouncedRepublish(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	client := newPrivateDHTRuntimeTestHost(t)
	runtime, err := newPrivateDHTClientRuntime(ctx, client, []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "republish-host", "republish-infra")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })
	if err := runtime.waitPublished(ctx); err != nil {
		t.Fatal(err)
	}
	before := runtime.publicationCount()
	emitter, err := client.EventBus().Emitter(new(event.EvtLocalAddressesUpdated))
	if err != nil {
		t.Fatal(err)
	}
	defer emitter.Close()
	if err := emitter.Emit(event.EvtLocalAddressesUpdated{}); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for runtime.publicationCount() == before {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("local address update did not trigger a debounced provider republish")
		}
	}
}

func TestPrivateDHTAddressEventRepublishesThroughHealthyRoutingPeerWhenConfiguredBootstrapIsOffline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	configuredBootstrap := newPrivateDHTRuntimeTestHost(t)
	configuredDHT, err := dht.New(ctx, configuredBootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	client := newPrivateDHTRuntimeTestHost(t)
	runtime, err := newPrivateDHTClientRuntime(ctx, client, []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(configuredBootstrap),
	}, "republish-routing-host", "republish-routing-infra")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })
	if err := runtime.waitPublished(ctx); err != nil {
		t.Fatal(err)
	}

	routingPeer := newPrivateDHTRuntimeTestHost(t)
	routingDHT, err := dht.New(ctx, routingPeer,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = routingDHT.Close() })
	if err := client.Connect(ctx, privateDHTRuntimeTestAddrInfo(routingPeer)); err != nil {
		t.Fatal(err)
	}
	if err := waitForPrivateDHTRuntimeTestPeer(ctx, runtime.dht, routingPeer.ID()); err != nil {
		t.Fatal(err)
	}
	if err := configuredDHT.Close(); err != nil {
		t.Fatal(err)
	}
	if err := configuredBootstrap.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for !runtime.isHealthyNow() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !runtime.isHealthyNow() {
		t.Fatal("private DHT lost health despite another connected routing peer")
	}

	before := runtime.publicationCount()
	emitter, err := client.EventBus().Emitter(new(event.EvtLocalAddressesUpdated))
	if err != nil {
		t.Fatal(err)
	}
	defer emitter.Close()
	if err := emitter.Emit(event.EvtLocalAddressesUpdated{}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for runtime.publicationCount() == before && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if runtime.publicationCount() == before {
		t.Fatal("address change did not republish through the healthy routing peer")
	}
}

func TestPrivateDHTEventPumpDrainsWhileProviderPublishIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	client := newPrivateDHTRuntimeTestHost(t)
	runtime, err := newPrivateDHTClientRuntime(ctx, client, []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "event-pump-host", "event-pump-infra")
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.waitPublished(ctx); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce atomic.Bool
	runtime.closeMu.Lock()
	runtime.publishProvider = func(publishCtx context.Context) error {
		if startedOnce.CompareAndSwap(false, true) {
			close(started)
		}
		select {
		case <-release:
			return nil
		case <-publishCtx.Done():
			return publishCtx.Err()
		}
	}
	runtime.closeMu.Unlock()
	emitter, err := client.EventBus().Emitter(new(event.EvtLocalAddressesUpdated))
	if err != nil {
		t.Fatal(err)
	}
	defer emitter.Close()
	if err := emitter.Emit(event.EvtLocalAddressesUpdated{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("maintenance publish did not enter the blocking test seam")
	}
	emitted := make(chan error, 1)
	go func() {
		for i := 0; i < 64; i++ {
			if err := emitter.Emit(event.EvtLocalAddressesUpdated{}); err != nil {
				emitted <- err
				return
			}
		}
		emitted <- nil
	}()
	select {
	case err := <-emitted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked provider publish stalled the libp2p EventBus")
	}
	close(release)
	if err := runtime.close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPrivateDHTHealthDropsWhenRoutingPeersDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	client := newPrivateDHTRuntimeTestHost(t)
	runtime, err := newPrivateDHTClientRuntime(ctx, client, []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "health-host", "health-infra")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })
	if err := runtime.waitPublished(ctx); err != nil {
		t.Fatal(err)
	}
	if !runtime.isHealthyNow() {
		t.Fatal("ready private DHT is not healthy")
	}
	if err := bootstrapDHT.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bootstrap.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for runtime.isHealthyNow() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if runtime.isHealthyNow() {
		t.Fatal("private DHT retained healthy status after every routing peer disconnected")
	}
	if _, err := runtime.findProviders(context.Background(), bootstrap.ID()); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("unhealthy private DHT query error = %v", err)
	}
}

func TestPrivateDHTCloseWorkerIsContextBoundAndExactlyOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	runtime, err := newPrivateDHTClientRuntime(ctx, newPrivateDHTRuntimeTestHost(t), []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "bounded-close-host", "bounded-close-infra")
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var calls atomic.Int32
	runtime.closeDHT = func() error {
		calls.Add(1)
		<-release
		return nil
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer closeCancel()
	if err := runtime.close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("bounded close error = %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("close worker calls = %d, want 1", calls.Load())
	}
	closed := make(chan error, 1)
	go func() { closed <- runtime.close(context.Background()) }()
	close(release)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("retry started %d close workers, want 1", calls.Load())
	}
}

func TestPrivateDHTCloseErrorIsReportedOnceThenAllowsLifecycleConvergence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	runtime, err := newPrivateDHTClientRuntime(ctx, newPrivateDHTRuntimeTestHost(t), []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "close-error-host", "close-error-infra")
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	originalClose := runtime.closeDHT
	var calls atomic.Int32
	runtime.closeDHT = func() error {
		calls.Add(1)
		return errors.New("injected close diagnostic")
	}
	if err := runtime.close(context.Background()); err == nil {
		t.Fatal("first close did not report the DHT close diagnostic")
	}
	if err := runtime.close(context.Background()); err != nil {
		t.Fatalf("second close did not converge: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("DHT close calls = %d, want exactly 1", calls.Load())
	}
	if err := originalClose(); err != nil {
		t.Fatalf("test cleanup after partial close diagnostic: %v", err)
	}
}

func TestPrivateDHTCloseErrorAfterCallerTimeoutIsReportedByNextClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	runtime, err := newPrivateDHTClientRuntime(ctx, newPrivateDHTRuntimeTestHost(t), []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "late-close-error-host", "late-close-error-infra")
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	originalClose := runtime.closeDHT
	runtime.closeDHT = func() error {
		<-release
		_ = originalClose()
		return errors.New("late close diagnostic")
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer closeCancel()
	if err := runtime.close(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first close error = %v", err)
	}
	close(release)
	select {
	case <-runtime.closeDone:
	case <-time.After(time.Second):
		t.Fatal("close worker did not finish")
	}
	if err := runtime.close(context.Background()); err == nil || !strings.Contains(err.Error(), "late close diagnostic") {
		t.Fatalf("next close did not report the late diagnostic: %v", err)
	}
	if err := runtime.close(context.Background()); err != nil {
		t.Fatalf("third close did not converge: %v", err)
	}
}

func TestMobileNodeStopRetriesAfterPrivateDHTCloseDiagnosticWithoutRestartingHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPeerInfrastructureTestRelay(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	payload, err := json.Marshal(privateDHTRuntimeTestP2PAddresses(t, bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	node := NewMobileNode()
	if err := node.ConfigurePeerResolverStorePath(t.TempDir() + "/peer-tombstones.json"); err != nil {
		t.Fatal(err)
	}
	if err := node.ConfigurePeerInfrastructure(string(payload), string(payload), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := node.StartHost(nil); err != nil {
		t.Fatal(err)
	}
	node.mu.RLock()
	runtime := node.privateDHTRuntime
	hostBefore := node.h
	hostIDBefore := node.hostInstanceID
	node.mu.RUnlock()
	if runtime == nil || hostBefore == nil || hostIDBefore == "" {
		t.Fatal("StartHost did not publish the private DHT lifecycle")
	}
	if err := runtime.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	originalClose := runtime.closeDHT
	var calls atomic.Int32
	runtime.closeDHT = func() error {
		calls.Add(1)
		return errors.New("injected close diagnostic")
	}
	if err := node.stopWithContext(context.Background()); err == nil {
		t.Fatal("first Stop did not report the private DHT close diagnostic")
	}
	node.mu.RLock()
	retainedHost := node.h
	retainedHostID := node.hostInstanceID
	stopping := node.hostStopping
	node.mu.RUnlock()
	if retainedHost != hostBefore || retainedHostID != hostIDBefore || !stopping {
		t.Fatal("failed Stop replaced or discarded the one stopping Host lifecycle")
	}
	if err := node.stopWithContext(context.Background()); err != nil {
		t.Fatalf("retry Stop did not converge: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("DHT close calls = %d, want exactly 1", calls.Load())
	}
	if err := originalClose(); err != nil {
		t.Fatalf("test cleanup after partial close diagnostic: %v", err)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.h != nil || node.hostInstanceID != "" || node.hostStopping {
		t.Fatal("successful retry did not publish the stopped lifecycle")
	}
}

func TestMobileNodeStopWithResultTimesOutBlockedDHTCloseAndRetryClosesSameHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPeerInfrastructureTestRelay(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	payload, err := json.Marshal(privateDHTRuntimeTestP2PAddresses(t, bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	node := NewMobileNode()
	if err := node.ConfigurePeerResolverStorePath(t.TempDir() + "/peer-tombstones.json"); err != nil {
		t.Fatal(err)
	}
	if err := node.ConfigurePeerInfrastructure(string(payload), string(payload), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := node.StartHost(nil); err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	node.lifecycleStopTimeout = 50 * time.Millisecond
	runtime := node.privateDHTRuntime
	hostBefore := node.h
	hostIDBefore := node.hostInstanceID
	node.mu.Unlock()
	if err := runtime.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	originalClose := runtime.closeDHT
	runtime.closeDHT = func() error {
		<-release
		return originalClose()
	}
	if err := node.StopWithResult(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("bounded Stop error = %v", err)
	}
	node.mu.RLock()
	retainedHost := node.h
	retainedHostID := node.hostInstanceID
	stopping := node.hostStopping
	node.mu.RUnlock()
	if retainedHost != hostBefore || retainedHostID != hostIDBefore || !stopping {
		t.Fatal("timed-out Stop did not retain the same stopping Host")
	}
	if err := node.StopWithResult(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("retry Stop returned before DHT Close completed: %v", err)
	}
	node.mu.RLock()
	retainedHost = node.h
	retainedHostID = node.hostInstanceID
	stopping = node.hostStopping
	node.mu.RUnlock()
	if retainedHost != hostBefore || retainedHostID != hostIDBefore || !stopping {
		t.Fatal("retry Stop discarded the same stopping Host before DHT Close completed")
	}
	if _, err := node.StartHost(nil); err == nil {
		t.Fatal("StartHost accepted a replacement lifecycle while DHT Close was still running")
	}
	close(release)
	select {
	case <-runtime.closeDone:
	case <-time.After(time.Second):
		t.Fatal("released DHT close worker did not terminate")
	}
	if err := node.StopWithResult(); err != nil {
		t.Fatalf("Stop did not converge after DHT Close completed: %v", err)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.h != nil || node.hostInstanceID != "" || node.hostStopping {
		t.Fatal("retry Stop did not publish the stopped lifecycle")
	}
}

func TestPrivateDHTUsesHealthyProtocolBootstrapWhenPlainLibp2pPeerConnectsFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	plainPeer := newPrivateDHTRuntimeTestHost(t)
	healthyPeer := newPrivateDHTRuntimeTestHost(t)
	healthyDHT, err := dht.New(ctx, healthyPeer,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = healthyDHT.Close() })
	client := newPrivateDHTRuntimeTestHost(t)
	plainInfo := privateDHTRuntimeTestAddrInfo(plainPeer)
	healthyInfo := privateDHTRuntimeTestAddrInfo(healthyPeer)
	scripted := &privateDHTScriptedConnectHost{Host: client}
	scripted.connect = func(connectCtx context.Context, candidate peer.AddrInfo) error {
		if candidate.ID == healthyPeer.ID() {
			select {
			case <-time.After(100 * time.Millisecond):
			case <-connectCtx.Done():
				return connectCtx.Err()
			}
		}
		return client.Connect(connectCtx, candidate)
	}
	clientDHT, err := dht.New(ctx, scripted,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeClient),
		dht.BootstrapPeers(plainInfo, healthyInfo),
		dht.DisableAutoRefresh(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clientDHT.Close() })
	runtime := &privateDHTClientRuntime{
		host:           scripted,
		dht:            clientDHT,
		bootstrapPeers: []peer.AddrInfo{plainInfo, healthyInfo},
		ctx:            ctx,
	}
	if err := runtime.bootstrapOnce(); err != nil {
		t.Fatalf("healthy private-DHT bootstrap was blocked by plain libp2p peer: %v", err)
	}
	if clientDHT.RoutingTable().Find(healthyPeer.ID()) != healthyPeer.ID() {
		t.Fatal("healthy private-DHT bootstrap did not enter the routing table")
	}
	if client.Network().Connectedness(plainPeer.ID()) != network.Connected {
		t.Fatal("test did not establish the earlier plain libp2p connection")
	}
}

func TestPrivateDHTBootstrapRoundCancelsAndDrainsLosingDialWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	healthyPeer := newPrivateDHTRuntimeTestHost(t)
	healthyDHT, err := dht.New(ctx, healthyPeer,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = healthyDHT.Close() })
	losingPeer := newPrivateDHTRuntimeTestHost(t)
	client := newPrivateDHTRuntimeTestHost(t)
	healthyInfo := privateDHTRuntimeTestAddrInfo(healthyPeer)
	losingInfo := privateDHTRuntimeTestAddrInfo(losingPeer)
	var losingWorkerDrained atomic.Bool
	scripted := &privateDHTScriptedConnectHost{Host: client}
	scripted.connect = func(connectCtx context.Context, candidate peer.AddrInfo) error {
		if candidate.ID == losingPeer.ID() {
			<-connectCtx.Done()
			time.Sleep(50 * time.Millisecond)
			losingWorkerDrained.Store(true)
			return connectCtx.Err()
		}
		return client.Connect(connectCtx, candidate)
	}
	clientDHT, err := dht.New(ctx, scripted,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeClient),
		dht.BootstrapPeers(healthyInfo),
		dht.DisableAutoRefresh(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clientDHT.Close() })
	runtime := &privateDHTClientRuntime{
		host:              scripted,
		dht:               clientDHT,
		bootstrapPeers:    []peer.AddrInfo{losingInfo, healthyInfo},
		ctx:               ctx,
		knownRoutingPeers: make(map[peer.ID]struct{}),
	}
	if err := runtime.bootstrapOnce(); err != nil {
		t.Fatal(err)
	}
	if !losingWorkerDrained.Load() {
		t.Fatal("bootstrap round returned before its losing dial worker drained")
	}
}

func TestPrivateDHTRemembersEveryRoutingPeerUntilItsDisconnectEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := newPrivateDHTRuntimeTestHost(t)
	first := newPrivateDHTRuntimeTestHost(t)
	second := newPrivateDHTRuntimeTestHost(t)
	for _, candidate := range []host.Host{first, second} {
		if err := client.Connect(ctx, privateDHTRuntimeTestAddrInfo(candidate)); err != nil {
			t.Fatal(err)
		}
	}
	clientDHT, err := dht.New(ctx, client,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeClient),
		dht.DisableAutoRefresh(),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clientDHT.Close() })
	for _, candidate := range []peer.ID{first.ID(), second.ID()} {
		added, err := clientDHT.RoutingTable().TryAddPeer(candidate, true, true)
		if err != nil || !added {
			t.Fatalf("add routing peer %s: added=%t err=%v", candidate, added, err)
		}
	}
	runtime := &privateDHTClientRuntime{
		host:              client,
		dht:               clientDHT,
		knownRoutingPeers: make(map[peer.ID]struct{}),
	}
	if !runtime.hasConnectedRoutingPeer() {
		t.Fatal("connected routing peers were not detected")
	}
	runtime.closeMu.Lock()
	knownCount := len(runtime.knownRoutingPeers)
	runtime.closeMu.Unlock()
	if knownCount != 2 {
		t.Fatalf("remembered routing peers = %d, want 2", knownCount)
	}
	clientDHT.RoutingTable().RemovePeer(second.ID())
	if !runtime.isMaintenanceEvent(event.EvtPeerConnectednessChanged{
		Peer:          second.ID(),
		Connectedness: network.NotConnected,
	}) {
		t.Fatal("removed routing peer disconnect did not trigger maintenance")
	}
}

func TestPrivateDHTUsesFirstHealthyBootstrapWithoutWaitingForTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	badID := newIdentifyAdapterTestHost(t).ID()
	blackhole, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = blackhole.Close() })
	go func() {
		conn, acceptErr := blackhole.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		<-ctx.Done()
	}()
	badPort := blackhole.Addr().(*net.TCPAddr).Port
	badAddr := ma.StringCast("/ip4/127.0.0.1/tcp/" + strconv.Itoa(badPort))
	started := time.Now()
	runtime, err := newPrivateDHTClientRuntime(ctx, newPrivateDHTRuntimeTestHost(t), []peer.AddrInfo{
		{ID: badID, Addrs: []ma.Multiaddr{badAddr}},
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "fast-bootstrap-host", "fast-bootstrap-infra")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.close(context.Background()) })
	readyCtx, readyCancel := context.WithTimeout(ctx, 2*time.Second)
	defer readyCancel()
	if err := runtime.waitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed >= 2*time.Second {
		t.Fatalf("healthy bootstrap was delayed by a failed candidate: %s", elapsed)
	}
}

func TestPrivateDHTClientRejectsSelfAndCircuitBootstrapCandidates(t *testing.T) {
	h := newPrivateDHTRuntimeTestHost(t)
	_, err := newPrivateDHTClientRuntime(context.Background(), h, []peer.AddrInfo{{
		ID:    h.ID(),
		Addrs: h.Addrs(),
	}}, "self-host", "self-infra")
	if err == nil {
		t.Fatal("private DHT accepted its own Host as a bootstrap")
	}

	bootstrapID := newIdentifyAdapterTestHost(t).ID()
	circuit, err := ma.NewMultiaddr("/ip4/127.0.0.1/tcp/31003/p2p/" + bootstrapID.String() + "/p2p-circuit")
	if err != nil {
		t.Fatal(err)
	}
	_, err = newPrivateDHTClientRuntime(context.Background(), h, []peer.AddrInfo{{
		ID:    bootstrapID,
		Addrs: []ma.Multiaddr{circuit},
	}}, "circuit-host", "circuit-infra")
	if err == nil {
		t.Fatal("private DHT accepted a circuit bootstrap address")
	}
}

func TestPrivateDHTClientCloseCancelsAndDrainsAcceptedOperation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bootstrap := newPrivateDHTRuntimeTestHost(t)
	bootstrapDHT, err := dht.New(ctx, bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	runtime, err := newPrivateDHTClientRuntime(ctx, newPrivateDHTRuntimeTestHost(t), []peer.AddrInfo{
		privateDHTRuntimeTestAddrInfo(bootstrap),
	}, "close-host", "close-infra")
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.waitReady(ctx); err != nil {
		t.Fatal(err)
	}

	operationCtx, _, finish, err := runtime.beginOperation(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- runtime.close(context.Background()) }()
	select {
	case <-operationCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("close did not cancel the accepted operation")
	}
	select {
	case err := <-closed:
		t.Fatalf("close returned before operation drain: %v", err)
	default:
	}
	finish()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not resume after operation drain")
	}
}

func TestCollectPrivateDHTProviderBatchRejectsUnboundedAddresses(t *testing.T) {
	target := newIdentifyAdapterTestHost(t).ID()
	addresses := make([]ma.Multiaddr, 0, maxResolvedPeerRecordRawAddresses+1)
	for i := 0; i <= maxResolvedPeerRecordRawAddresses; i++ {
		address, err := ma.NewMultiaddr("/ip4/127.0.0.1/tcp/" + strconv.Itoa(10000+i))
		if err != nil {
			t.Fatal(err)
		}
		addresses = append(addresses, address)
	}
	results := make(chan peer.AddrInfo, 1)
	results <- peer.AddrInfo{ID: target, Addrs: addresses}
	close(results)
	if _, err := collectPrivateDHTProviderBatch(context.Background(), target, results); err == nil {
		t.Fatal("collector accepted an unbounded address batch")
	}
}

type privateDHTRuntimeTestFinder struct {
	target peer.ID
	addrs  []ma.Multiaddr
	calls  int
}

func (f *privateDHTRuntimeTestFinder) findProviders(_ context.Context, target peer.ID) (dhtProviderBatch, error) {
	f.calls++
	if target != f.target {
		return dhtProviderBatch{}, errors.New("unexpected target")
	}
	return dhtProviderBatch{providers: []peer.AddrInfo{{ID: target, Addrs: f.addrs}}, complete: true}, nil
}

func newPrivateDHTRuntimeTestHost(t *testing.T) host.Host {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func privateDHTRuntimeTestAddrInfo(h host.Host) peer.AddrInfo {
	return peer.AddrInfo{ID: h.ID(), Addrs: append([]ma.Multiaddr(nil), h.Addrs()...)}
}

func privateDHTRuntimeTestP2PAddresses(t *testing.T, h host.Host) []string {
	t.Helper()
	addresses := make([]string, 0, len(h.Network().ListenAddresses()))
	for _, address := range h.Network().ListenAddresses() {
		addresses = append(addresses, address.Encapsulate(ma.StringCast("/p2p/"+h.ID().String())).String())
	}
	if len(addresses) == 0 {
		t.Fatal("test Host has no listen addresses")
	}
	return addresses
}

func waitForPrivateDHTRuntimeTestPeer(ctx context.Context, instance *dht.IpfsDHT, target peer.ID) error {
	if err := instance.Bootstrap(ctx); err != nil {
		return err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if instance.RoutingTable().Find(target) == target {
			return nil
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
