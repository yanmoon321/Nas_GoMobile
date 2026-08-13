package nasapp

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	circuitv2proto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	ma "github.com/multiformats/go-multiaddr"
	msmux "github.com/multiformats/go-multistream"
)

func TestConfiguredStartHostMaintainsTwoReservationsAcrossRelayFailure(t *testing.T) {
	relays := make([]host.Host, 0, 3)
	configuredAddresses := make([]string, 0, 12)
	for range 3 {
		relay := newPeerInfrastructureTestRelay(t)
		relays = append(relays, relay)
		added := 0
		for _, addr := range relay.Network().ListenAddresses() {
			configuredAddresses = append(configuredAddresses,
				addr.Encapsulate(ma.StringCast("/p2p/"+relay.ID().String())).String())
			added++
			if added == 4 {
				break
			}
		}
	}
	bootstrap, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("create bootstrap: %v", err)
	}
	t.Cleanup(func() { _ = bootstrap.Close() })
	bootstrapDHT, err := dht.New(context.Background(), bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatalf("create private DHT bootstrap: %v", err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	var bootstrapAddr ma.Multiaddr
	for _, address := range bootstrap.Network().ListenAddresses() {
		if _, err := address.ValueForProtocol(ma.P_CIRCUIT); err == nil {
			continue
		}
		bootstrapAddr = address.Encapsulate(ma.StringCast("/p2p/" + bootstrap.ID().String()))
		break
	}
	if bootstrapAddr == nil {
		t.Fatal("bootstrap Host has no direct listen address")
	}

	node := NewMobileNode()
	t.Cleanup(func() {
		if err := node.StopWithResult(); err != nil {
			t.Errorf("StopWithResult() error = %v", err)
		}
	})
	if err := node.ConfigurePeerResolverStorePath(t.TempDir() + "/peer-tombstones.json"); err != nil {
		t.Fatalf("ConfigurePeerResolverStorePath() error = %v", err)
	}
	if err := node.ConfigurePeerInfrastructure(
		peerAddressJSON(t, configuredAddresses...),
		peerAddressJSON(t, bootstrapAddr.String()),
		2,
	); err != nil {
		t.Fatalf("ConfigurePeerInfrastructure() error = %v", err)
	}
	started, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	if started.InfrastructureMode != "explicit_pool" || started.RelayCandidateCount != 3 ||
		started.BootstrapCandidateCount != 1 || started.DesiredRelayReservations != 2 {
		t.Fatalf("StartHost infrastructure diagnostics = %+v", started)
	}
	node.mu.RLock()
	clientHost := node.h
	node.mu.RUnlock()
	if clientHost == nil {
		t.Fatal("StartHost did not publish a Host")
	}
	capabilities := node.GetTransportCapabilitiesV1()
	if capabilities == nil || capabilities.InfrastructureMode != "explicit_pool" ||
		capabilities.RelayCandidateCount != 3 || capabilities.BootstrapCandidateCount != 1 ||
		capabilities.DesiredRelayReservations != 2 || capabilities.InfrastructureFingerprint == "" ||
		capabilities.InfrastructureFingerprint != started.InfrastructureFingerprint {
		t.Fatalf("running Host capabilities lost infrastructure diagnostics: %+v", capabilities)
	}

	initial := waitForRelaySet(t, clientHost, 2, 15*time.Second)
	node.mu.RLock()
	privateDHTRuntime := node.privateDHTRuntime
	node.mu.RUnlock()
	if privateDHTRuntime == nil {
		t.Fatal("configured BootstrapPool has no private DHT owner")
	}
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer readyCancel()
	if err := privateDHTRuntime.waitReady(readyCtx); err != nil {
		t.Fatalf("private DHT bootstrap did not become ready: %v", err)
	}
	if got := clientHost.Network().Connectedness(bootstrap.ID()); got != network.Connected {
		t.Fatalf("private DHT owner did not connect stored bootstrap: %s", got)
	}
	failedRelay := initial[0]
	for _, relay := range relays {
		if relay.ID() == failedRelay {
			if err := relay.Close(); err != nil {
				t.Fatalf("close active relay %s: %v", failedRelay, err)
			}
			break
		}
	}

	recovered := waitForRelaySetExcluding(t, clientHost, 2, failedRelay, 15*time.Second)
	if len(recovered) != 2 {
		t.Fatalf("recovered relay set = %v, want 2", recovered)
	}
	node.mu.RLock()
	gotHost := node.h
	gotHostInstanceID := node.hostInstanceID
	node.mu.RUnlock()
	if gotHost != clientHost || gotHostInstanceID != started.HostInstanceID {
		t.Fatalf("relay recovery replaced Host: pointerChanged=%v hostInstanceID=%q want=%q",
			gotHost != clientHost, gotHostInstanceID, started.HostInstanceID)
	}

	if err := node.StopWithResult(); err != nil {
		t.Fatalf("StopWithResult() error = %v", err)
	}
	restarted, err := node.StartHost(started.PrivKeyBytes)
	if err != nil {
		t.Fatalf("StartHost() after explicit Stop error = %v", err)
	}
	if restarted.InfrastructureMode != "explicit_pool" || restarted.RelayCandidateCount != 3 ||
		restarted.BootstrapCandidateCount != 1 || restarted.DesiredRelayReservations != 2 {
		t.Fatalf("explicit infrastructure did not survive Stop: %+v", restarted)
	}
	if restarted.PeerID != started.PeerID || restarted.HostInstanceID == started.HostInstanceID {
		t.Fatalf("Stop/Start identity = peer %q host %q, want peer %q and a new Host identity",
			restarted.PeerID, restarted.HostInstanceID, started.PeerID)
	}
	node.mu.RLock()
	restartedHost := node.h
	restartedPrivateDHT := node.privateDHTRuntime
	node.mu.RUnlock()
	if restartedHost == nil || restartedPrivateDHT == nil {
		t.Fatal("restarted Host or private DHT runtime was not published")
	}
	waitForRelaySetExcluding(t, restartedHost, 2, failedRelay, 15*time.Second)
	restartReadyCtx, restartReadyCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer restartReadyCancel()
	if err := restartedPrivateDHT.waitReady(restartReadyCtx); err != nil {
		t.Fatalf("restarted private DHT did not become ready: %v", err)
	}
	if got := restartedHost.Network().Connectedness(bootstrap.ID()); got != network.Connected {
		t.Fatalf("private DHT did not restore bootstrap after Host restart: %s", got)
	}
}

func TestPeerConnectionAcquireDiscoversTargetByPeerIDThroughPrivateDHT(t *testing.T) {
	relay := newPeerInfrastructureTestRelay(t)
	relayAddr := firstDirectPeerAddress(t, relay)

	bootstrap, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("create bootstrap: %v", err)
	}
	t.Cleanup(func() { _ = bootstrap.Close() })
	bootstrapDHT, err := dht.New(
		context.Background(),
		bootstrap,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		t.Fatalf("create private DHT bootstrap: %v", err)
	}
	t.Cleanup(func() { _ = bootstrapDHT.Close() })
	bootstrapAddr := firstDirectPeerAddress(t, bootstrap)

	startNode := func(name string) (*MobileNode, *StartHostResult) {
		t.Helper()
		node := NewMobileNode()
		t.Cleanup(func() {
			if err := node.StopWithResult(); err != nil {
				t.Errorf("stop %s node: %v", name, err)
			}
		})
		if err := node.ConfigurePeerResolverStorePath(t.TempDir() + "/" + name + "-peer-tombstones.json"); err != nil {
			t.Fatalf("configure %s resolver store: %v", name, err)
		}
		if err := node.ConfigurePeerInfrastructure(
			peerAddressJSON(t, relayAddr.String()),
			peerAddressJSON(t, bootstrapAddr.String()),
			1,
		); err != nil {
			t.Fatalf("configure %s infrastructure: %v", name, err)
		}
		started, err := node.StartHost(nil)
		if err != nil {
			t.Fatalf("start %s node: %v", name, err)
		}
		return node, started
	}

	targetNode, targetStarted := startNode("target")
	targetNode.mu.RLock()
	targetHost := targetNode.h
	targetDHT := targetNode.privateDHTRuntime
	targetNode.mu.RUnlock()
	if targetHost == nil || targetDHT == nil {
		t.Fatal("target node has no Host or private DHT runtime")
	}
	waitForRelaySet(t, targetHost, 1, 10*time.Second)
	publishCtx, publishCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer publishCancel()
	if err := targetDHT.waitPublished(publishCtx); err != nil {
		t.Fatalf("target did not publish itself: %v", err)
	}
	publicationBeforeRelayRefresh := targetDHT.publicationCount()
	targetDHT.signalMaintenance()
	waitForCondition(t, 10*time.Second, func() bool {
		return targetDHT.publicationCount() > publicationBeforeRelayRefresh
	}, "target DHT publication after relay reservation")

	clientNode, _ := startNode("client")
	clientNode.mu.RLock()
	clientHost := clientNode.h
	clientDHT := clientNode.privateDHTRuntime
	clientRuntime := clientNode.identifyRuntime
	clientNode.mu.RUnlock()
	if clientHost == nil || clientDHT == nil || clientRuntime == nil {
		t.Fatal("client node did not publish Host, resolver, and private DHT runtime")
	}
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer readyCancel()
	if err := clientDHT.waitReady(readyCtx); err != nil {
		t.Fatalf("client private DHT did not become ready: %v", err)
	}
	targetID, err := peer.Decode(targetStarted.PeerID)
	if err != nil {
		t.Fatalf("decode target peer ID: %v", err)
	}
	if got := clientHost.Network().ConnsToPeer(targetID); len(got) != 0 {
		t.Fatalf("client already connected to target before acquire: %d", len(got))
	}
	if got := clientHost.Peerstore().Addrs(targetID); len(got) != 0 {
		t.Fatalf("client peerstore was pre-seeded with target addresses: %v", got)
	}

	type firstConnection struct {
		conn network.Conn
	}
	firstTargetConnection := make(chan firstConnection, 1)
	notifiee := &network.NotifyBundle{ConnectedF: func(_ network.Network, conn network.Conn) {
		if conn.RemotePeer() != targetID {
			return
		}
		select {
		case firstTargetConnection <- firstConnection{conn: conn}:
		default:
		}
	}}
	clientHost.Network().Notify(notifiee)
	t.Cleanup(func() { clientHost.Network().StopNotify(notifiee) })

	const businessProtocol protocol.ID = "/wxb/test/peer-id-only/1.0.0"
	handlerResult := make(chan error, 1)
	targetHost.SetStreamHandler(businessProtocol, func(stream network.Stream) {
		defer stream.Close()
		request := make([]byte, len("ping"))
		if _, err := io.ReadFull(stream, request); err != nil {
			handlerResult <- fmt.Errorf("read request: %w", err)
			return
		}
		if string(request) != "ping" {
			handlerResult <- fmt.Errorf("request = %q, want ping", request)
			return
		}
		_, err := stream.Write([]byte("pong"))
		handlerResult <- err
	})
	t.Cleanup(func() { targetHost.RemoveStreamHandler(businessProtocol) })

	type acquireResult struct {
		lease *PeerConnectionLeaseV1
		err   error
	}
	result := make(chan acquireResult, 1)
	go func() {
		lease, acquireErr := clientNode.AcquirePeerConnectionV1(
			targetStarted.PeerID,
			"mailbox",
			"private-dht-peer-id-only",
		)
		result <- acquireResult{lease: lease, err: acquireErr}
	}()
	select {
	case acquired := <-result:
		if acquired.err != nil {
			t.Fatalf("acquire target by PeerID: %v", acquired.err)
		}
		if acquired.lease == nil || acquired.lease.TargetPeerID != targetStarted.PeerID ||
			acquired.lease.Purpose != "mailbox" || acquired.lease.LeaseID == "" {
			t.Fatalf("PeerID-only acquire lease = %+v", acquired.lease)
		}
		released := false
		defer func() {
			if !released {
				if err := clientNode.ReleasePeerConnectionV1(acquired.lease.LeaseID); err != nil {
					t.Errorf("cleanup PeerID-only lease: %v", err)
				}
			}
		}()
		var observedTargetConn network.Conn
		select {
		case first := <-firstTargetConnection:
			if first.conn == nil {
				t.Fatal("first target connection is nil")
			}
			if !first.conn.Stat().Limited {
				t.Fatalf("first target connection is not limited: %s", first.conn.RemoteMultiaddr())
			}
			if _, circuitErr := first.conn.RemoteMultiaddr().ValueForProtocol(ma.P_CIRCUIT); circuitErr != nil {
				t.Fatalf("first target connection is not a relay circuit: %s", first.conn.RemoteMultiaddr())
			}
			observedTargetConn = first.conn
		case <-time.After(time.Second):
			t.Fatal("did not observe first target connection")
		}
		if got := clientHost.Network().Connectedness(targetID); got != network.Connected && got != network.Limited {
			t.Fatalf("PeerID-only acquire target connectedness = %s, want Connected or Limited", got)
		}
		resolutionCtx, resolutionCancel := context.WithTimeout(context.Background(), time.Second)
		resolution, resolveErr := clientRuntime.resolve(resolutionCtx, targetID)
		resolutionCancel()
		if resolveErr != nil {
			t.Fatalf("inspect cached PeerID-only resolution: %v", resolveErr)
		}
		if !resolution.cacheHit || len(resolution.dialSet.candidates) == 0 {
			t.Fatalf("PeerID-only resolution = cacheHit %t, candidates %d", resolution.cacheHit, len(resolution.dialSet.candidates))
		}
		for _, candidate := range resolution.dialSet.candidates {
			if candidate.source != peerAddressSourceDHT {
				t.Fatalf("PeerID-only candidate source = %s, want %s", candidate.source, peerAddressSourceDHT)
			}
		}
		streamCtx, streamCancel := context.WithTimeout(context.Background(), 3*time.Second)
		stream, streamErr := observedTargetConn.NewStream(network.WithAllowLimitedConn(streamCtx, "peer-id-only-business-probe"))
		if streamErr != nil {
			streamCancel()
			t.Fatalf("open business stream on observed target connection: %v", streamErr)
		}
		if err := stream.SetProtocol(businessProtocol); err != nil {
			_ = stream.Reset()
			streamCancel()
			t.Fatalf("set business protocol on observed target connection: %v", err)
		}
		if err := msmux.SelectProtoOrFail(businessProtocol, stream); err != nil {
			_ = stream.Reset()
			streamCancel()
			t.Fatalf("negotiate business protocol on observed target connection: %v", err)
		}
		if !observedTargetConn.Stat().Limited {
			_ = stream.Close()
			streamCancel()
			t.Fatalf("business stream connection is not limited: %s", observedTargetConn.RemoteMultiaddr())
		}
		if _, circuitErr := observedTargetConn.RemoteMultiaddr().ValueForProtocol(ma.P_CIRCUIT); circuitErr != nil {
			_ = stream.Close()
			streamCancel()
			t.Fatalf("business stream connection is not a relay circuit: %s", observedTargetConn.RemoteMultiaddr())
		}
		if _, streamErr = stream.Write([]byte("ping")); streamErr == nil {
			response := make([]byte, len("pong"))
			_, streamErr = io.ReadFull(stream, response)
			if streamErr == nil && string(response) != "pong" {
				streamErr = fmt.Errorf("response = %q, want pong", response)
			}
		}
		_ = stream.Close()
		streamCancel()
		if streamErr != nil {
			t.Fatalf("business stream after PeerID-only acquire: %v", streamErr)
		}
		select {
		case handlerErr := <-handlerResult:
			if handlerErr != nil {
				t.Fatalf("target business handler: %v", handlerErr)
			}
		case <-time.After(time.Second):
			t.Fatal("target business handler did not complete")
		}
		if err := clientNode.ReleasePeerConnectionV1(acquired.lease.LeaseID); err != nil {
			t.Fatalf("release PeerID-only lease: %v", err)
		}
		released = true
	case <-time.After(15 * time.Second):
		t.Fatal("PeerID-only acquire did not finish")
	}
}

func firstDirectPeerAddress(t *testing.T, value host.Host) ma.Multiaddr {
	t.Helper()
	for _, address := range value.Network().ListenAddresses() {
		if _, err := address.ValueForProtocol(ma.P_CIRCUIT); err == nil {
			continue
		}
		return address.Encapsulate(ma.StringCast("/p2p/" + value.ID().String()))
	}
	t.Fatalf("Host %s has no direct listen address", value.ID())
	return nil
}

func newPeerInfrastructureTestRelay(t *testing.T) host.Host {
	t.Helper()
	relay, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.DisableRelay(),
		libp2p.EnableRelayService(),
		libp2p.ForceReachabilityPublic(),
		libp2p.AddrsFactory(func(addrs []ma.Multiaddr) []ma.Multiaddr {
			result := append([]ma.Multiaddr(nil), addrs...)
			for i, addr := range result {
				if strings.HasPrefix(addr.String(), "/ip4/127.0.0.1/") {
					result[i] = ma.StringCast("/dns/libp2p.internal" + strings.TrimPrefix(addr.String(), "/ip4/127.0.0.1"))
				}
			}
			return result
		}),
	)
	if err != nil {
		t.Fatalf("create relay: %v", err)
	}
	t.Cleanup(func() { _ = relay.Close() })
	waitForCondition(t, time.Second, func() bool {
		return slices.Contains(relay.Mux().Protocols(), circuitv2proto.ProtoIDv2Hop)
	}, "relay protocol registration")
	return relay
}

func waitForRelaySet(t *testing.T, client host.Host, count int, timeout time.Duration) []peer.ID {
	t.Helper()
	var relays []peer.ID
	waitForCondition(t, timeout, func() bool {
		relays = usedInfrastructureRelays(client)
		return len(relays) == count
	}, "expected relay reservation count")
	return relays
}

func waitForRelaySetExcluding(t *testing.T, client host.Host, count int, excluded peer.ID, timeout time.Duration) []peer.ID {
	t.Helper()
	var relays []peer.ID
	waitForCondition(t, timeout, func() bool {
		relays = usedInfrastructureRelays(client)
		return len(relays) == count && !slices.Contains(relays, excluded)
	}, "replacement relay reservations")
	return relays
}

func usedInfrastructureRelays(client host.Host) []peer.ID {
	unique := make(map[peer.ID]struct{})
	for _, advertised := range client.Addrs() {
		withoutCircuit, circuit := ma.SplitLast(advertised)
		if circuit == nil || circuit.Protocol().Code != ma.P_CIRCUIT {
			continue
		}
		_, relayComponent := ma.SplitLast(withoutCircuit)
		if relayComponent == nil || relayComponent.Protocol().Code != ma.P_P2P {
			continue
		}
		relayID, err := peer.Decode(relayComponent.Value())
		if err == nil {
			unique[relayID] = struct{}{}
		}
	}
	result := make([]peer.ID, 0, len(unique))
	for id := range unique {
		result = append(result, id)
	}
	slices.Sort(result)
	return result
}

func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool, description string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !condition() {
		t.Fatalf("timed out waiting for %s", description)
	}
}
