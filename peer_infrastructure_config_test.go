package nasapp

import (
	"crypto/rand"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"testing"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestNewPeerInfrastructureConfigNormalizesIndependentPools(t *testing.T) {
	relayA := newTestPeerID(t)
	relayB := newTestPeerID(t)
	relayC := newTestPeerID(t)
	bootstrapB := newTestPeerID(t)
	config, err := newPeerInfrastructureConfig(
		[]peer.AddrInfo{
			{ID: relayA, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.1/tcp/31003")}},
			{ID: relayA, Addrs: []ma.Multiaddr{
				ma.StringCast("/ip4/192.0.2.1/tcp/31003"),
				ma.StringCast("/ip4/192.0.2.1/udp/31003/quic-v1"),
			}},
			{ID: relayB, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.2/tcp/31003")}},
			{ID: relayC, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.3/tcp/31003")}},
		},
		[]peer.AddrInfo{
			{ID: relayA, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/198.51.100.1/tcp/4001")}},
			{ID: bootstrapB, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/198.51.100.2/tcp/4001")}},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if got := len(config.relayPool); got != 3 {
		t.Fatalf("relay count = %d, want 3", got)
	}
	if got := len(config.relayPool[0].Addrs); got != 2 {
		t.Fatalf("merged relay-a address count = %d, want 2", got)
	}
	if config.desiredRelayReservations != 2 {
		t.Fatalf("desired relay reservations = %d, want 2", config.desiredRelayReservations)
	}
	if got := len(config.bootstrapPool); got != 2 {
		t.Fatalf("bootstrap count = %d, want 2", got)
	}
	if config.bootstrapPool[0].ID != relayA {
		t.Fatalf("bootstrap role lost shared peer %q", relayA)
	}
}

func TestNewPeerInfrastructureConfigRejectsEmptyRelayPool(t *testing.T) {
	if _, err := newPeerInfrastructureConfig(nil, nil); err == nil {
		t.Fatal("expected an empty relay pool to be rejected")
	}
}

func TestNewPeerInfrastructureConfigRejectsIncompletePeer(t *testing.T) {
	tests := []struct {
		name   string
		relays []peer.AddrInfo
	}{
		{
			name: "empty peer ID",
			relays: []peer.AddrInfo{{
				Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.1/tcp/31003")},
			}},
		},
		{
			name: "invalid peer ID",
			relays: []peer.AddrInfo{{
				ID:    peer.ID("not-a-multihash"),
				Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.1/tcp/31003")},
			}},
		},
		{
			name:   "empty address set",
			relays: []peer.AddrInfo{{ID: newTestPeerID(t)}},
		},
		{
			name: "empty address",
			relays: []peer.AddrInfo{{
				ID:    newTestPeerID(t),
				Addrs: []ma.Multiaddr{nil},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := newPeerInfrastructureConfig(tt.relays, nil); err == nil {
				t.Fatal("expected incomplete relay to be rejected")
			}
		})
	}
}

func TestDefaultPeerInfrastructureConfigPreservesLegacyRelay(t *testing.T) {
	config, err := defaultPeerInfrastructureConfig()
	if err != nil {
		t.Fatal(err)
	}
	legacy := getDefaultRelayAddrInfo()
	if len(config.relayPool) != 1 || config.relayPool[0].ID != legacy.ID {
		t.Fatalf("default relay pool = %+v, want legacy relay %s", config.relayPool, legacy.ID)
	}
	if config.desiredRelayReservations != 1 {
		t.Fatalf("default desired reservations = %d, want 1", config.desiredRelayReservations)
	}
	if len(config.bootstrapPool) != 0 {
		t.Fatalf("default bootstrap pool = %+v, want empty until private DHT is implemented", config.bootstrapPool)
	}
	if !reflect.DeepEqual(config.relayPool[0].Addrs, legacy.Addrs) {
		t.Fatalf("default relay addresses = %v, want legacy TCP/QUIC %v", config.relayPool[0].Addrs, legacy.Addrs)
	}
}

func TestNewPeerInfrastructureConfigCopiesInputAddresses(t *testing.T) {
	original := ma.StringCast("/ip4/192.0.2.1/tcp/31003")
	config, err := newPeerInfrastructureConfig([]peer.AddrInfo{{
		ID:    newTestPeerID(t),
		Addrs: []ma.Multiaddr{original},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}

	original[0] = ma.StringCast("/dns4/relay.invalid")[0]
	if got := config.relayPool[0].Addrs[0].String(); got != "/ip4/192.0.2.1/tcp/31003" {
		t.Fatalf("normalized address changed with caller input: %s", got)
	}
}

func TestStartHostPassesDesiredReservationCountAfterStaticRelayPool(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "host_lifecycle.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}

	found := false
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || selectorName(call.Fun) != "EnableAutoRelayWithStaticRelays" || len(call.Args) != 2 {
			return true
		}
		if selectorName(call.Args[0]) != "relayPool" {
			return true
		}
		desired, ok := call.Args[1].(*ast.CallExpr)
		if !ok || selectorName(desired.Fun) != "WithNumRelays" || len(desired.Args) != 1 {
			return true
		}
		found = selectorName(desired.Args[0]) == "desiredRelayReservations"
		return !found
	})
	if !found {
		t.Fatal("StartHost must pass WithNumRelays(desiredRelayReservations) after the static relay pool")
	}
}

func selectorName(expression ast.Expr) string {
	selector, ok := expression.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	return selector.Sel.Name
}

func newTestPeerID(t *testing.T) peer.ID {
	t.Helper()
	privateKey, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
