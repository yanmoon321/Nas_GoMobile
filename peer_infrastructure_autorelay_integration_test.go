package nasapp

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	circuitv2proto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	ma "github.com/multiformats/go-multiaddr"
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
	bootstrapAddr := bootstrap.Network().ListenAddresses()[0].Encapsulate(
		ma.StringCast("/p2p/" + bootstrap.ID().String()),
	)

	node := NewMobileNode()
	t.Cleanup(func() {
		if err := node.StopWithResult(); err != nil {
			t.Errorf("StopWithResult() error = %v", err)
		}
	})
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
	if got := clientHost.Network().Connectedness(bootstrap.ID()); got != network.NotConnected {
		t.Fatalf("stored bootstrap was dialed before a DHT owner existed: %s", got)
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
	node.mu.RUnlock()
	if restartedHost == nil {
		t.Fatal("restarted Host was not published")
	}
	waitForRelaySetExcluding(t, restartedHost, 2, failedRelay, 15*time.Second)
	if got := restartedHost.Network().Connectedness(bootstrap.ID()); got != network.NotConnected {
		t.Fatalf("stored bootstrap was dialed after Host restart: %s", got)
	}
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
