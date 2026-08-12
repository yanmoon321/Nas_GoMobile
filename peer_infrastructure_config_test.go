package nasapp

import (
	"crypto/rand"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestConfigurePeerInfrastructureAcceptsBoundedCompleteAddresses(t *testing.T) {
	node := &MobileNode{}
	relayA := newTestPeerID(t)
	relayB := newTestPeerID(t)
	bootstrap := newTestPeerID(t)

	err := node.ConfigurePeerInfrastructure(
		peerAddressJSON(t,
			"/ip4/192.0.2.1/tcp/31003/p2p/"+relayA.String(),
			"/ip4/192.0.2.1/udp/31003/quic-v1/p2p/"+relayA.String(),
			"/ip4/192.0.2.2/tcp/31003/p2p/"+relayB.String(),
		),
		peerAddressJSON(t, "/ip4/198.51.100.1/tcp/4001/p2p/"+bootstrap.String()),
		2,
	)
	if err != nil {
		t.Fatalf("ConfigurePeerInfrastructure() error = %v", err)
	}

	config, explicit, err := node.peerInfrastructureSnapshot()
	if err != nil {
		t.Fatalf("peerInfrastructureSnapshot() error = %v", err)
	}
	if !explicit {
		t.Fatal("configured infrastructure reported legacy fallback")
	}
	if len(config.relayPool) != 2 || len(config.relayPool[0].Addrs) != 2 {
		t.Fatalf("relay pool = %+v, want two peers with relay-a addresses merged", config.relayPool)
	}
	if len(config.bootstrapPool) != 1 || config.bootstrapPool[0].ID != bootstrap {
		t.Fatalf("bootstrap pool = %+v, want %s", config.bootstrapPool, bootstrap)
	}
	if config.desiredRelayReservations != 2 {
		t.Fatalf("desired reservations = %d, want 2", config.desiredRelayReservations)
	}
}

func TestPeerInfrastructureFingerprintIsOrderIndependentAndContentSensitive(t *testing.T) {
	relayA := newTestPeerID(t)
	relayB := newTestPeerID(t)
	first, err := newPeerInfrastructureConfig(
		[]peer.AddrInfo{
			{ID: relayA, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.1/tcp/31003")}},
			{ID: relayB, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.2/tcp/31003")}},
		}, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	first.desiredRelayReservations = 1
	second, err := newPeerInfrastructureConfig(
		[]peer.AddrInfo{
			{ID: relayB, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.2/tcp/31003")}},
			{ID: relayA, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.1/tcp/31003")}},
		}, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	second.desiredRelayReservations = 1
	changed := clonePeerInfrastructureConfig(second)
	changed.relayPool[0].Addrs = []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.9/tcp/31003")}

	firstFingerprint, err := peerInfrastructureFingerprint(first)
	if err != nil {
		t.Fatal(err)
	}
	secondFingerprint, err := peerInfrastructureFingerprint(second)
	if err != nil {
		t.Fatal(err)
	}
	changedFingerprint, err := peerInfrastructureFingerprint(changed)
	if err != nil {
		t.Fatal(err)
	}
	if firstFingerprint != secondFingerprint {
		t.Fatalf("equivalent pools have different fingerprints: %s != %s", firstFingerprint, secondFingerprint)
	}
	if firstFingerprint == changedFingerprint {
		t.Fatal("different relay addresses have the same fingerprint")
	}
}

func TestConfigurePeerInfrastructureRejectsInvalidBoundaryInput(t *testing.T) {
	relay := newTestPeerID(t)
	validRelay := peerAddressJSON(t, "/ip4/192.0.2.1/tcp/31003/p2p/"+relay.String())

	tests := []struct {
		name       string
		relays     string
		bootstraps string
		desired    int64
	}{
		{name: "relay payload is not an array", relays: `null`, bootstraps: `[]`, desired: 1},
		{name: "bootstrap payload is not an array", relays: validRelay, bootstraps: `{}`, desired: 1},
		{name: "transport address lacks peer identity", relays: `["/ip4/192.0.2.1/tcp/31003"]`, bootstraps: `[]`, desired: 1},
		{name: "invalid multiaddr", relays: `["not-a-multiaddr"]`, bootstraps: `[]`, desired: 1},
		{name: "empty relay pool", relays: `[]`, bootstraps: `[]`, desired: 1},
		{name: "zero desired reservations", relays: validRelay, bootstraps: `[]`, desired: 0},
		{name: "too many desired reservations", relays: validRelay, bootstraps: `[]`, desired: 3},
		{name: "desired exceeds distinct relays", relays: validRelay, bootstraps: `[]`, desired: 2},
		{name: "payload too large", relays: `[` + strings.Repeat(" ", maxPeerInfrastructureJSONBytes) + `]`, bootstraps: `[]`, desired: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := &MobileNode{}
			if err := node.ConfigurePeerInfrastructure(tt.relays, tt.bootstraps, tt.desired); err == nil {
				t.Fatal("ConfigurePeerInfrastructure() succeeded, want rejection")
			}
		})
	}
}

func TestConfigurePeerInfrastructureRejectsEntryAndPeerCountOverflow(t *testing.T) {
	relay := newTestPeerID(t)
	tooManyEntries := make([]string, maxPeerInfrastructureAddressEntries+1)
	for i := range tooManyEntries {
		tooManyEntries[i] = "/ip4/192.0.2.1/tcp/31003/p2p/" + relay.String()
	}

	tooManyPeers := make([]string, maxPeerInfrastructureDistinctPeers+1)
	for i := range tooManyPeers {
		tooManyPeers[i] = "/ip4/192.0.2.1/tcp/31003/p2p/" + newTestPeerID(t).String()
	}

	for name, relays := range map[string][]string{
		"entries": tooManyEntries,
		"peers":   tooManyPeers,
	} {
		t.Run(name, func(t *testing.T) {
			payload, err := json.Marshal(relays)
			if err != nil {
				t.Fatal(err)
			}
			if err := (&MobileNode{}).ConfigurePeerInfrastructure(string(payload), `[]`, 1); err == nil {
				t.Fatal("ConfigurePeerInfrastructure() accepted an oversized pool")
			}
		})
	}
}

func TestConfigurePeerInfrastructureIsIdempotentOnlyBeforeHostLifecycle(t *testing.T) {
	node := &MobileNode{}
	relayA := newTestPeerID(t)
	relayB := newTestPeerID(t)
	first := peerAddressJSON(t,
		"/ip4/192.0.2.1/tcp/31003/p2p/"+relayA.String(),
		"/ip4/192.0.2.2/tcp/31003/p2p/"+relayB.String(),
	)
	reordered := peerAddressJSON(t,
		"/ip4/192.0.2.2/tcp/31003/p2p/"+relayB.String(),
		"/ip4/192.0.2.1/tcp/31003/p2p/"+relayA.String(),
	)

	if err := node.ConfigurePeerInfrastructure(first, `[]`, 2); err != nil {
		t.Fatal(err)
	}
	if err := node.ConfigurePeerInfrastructure(reordered, `[]`, 2); err != nil {
		t.Fatalf("equivalent reordered configuration was not idempotent: %v", err)
	}
	if err := node.ConfigurePeerInfrastructure(first, `[]`, 1); err == nil {
		t.Fatal("different desired reservation count replaced accepted configuration")
	}

	node.mu.Lock()
	node.hostInstanceID = "published-host"
	node.mu.Unlock()
	if err := node.ConfigurePeerInfrastructure(first, `[]`, 2); err == nil {
		t.Fatal("configuration replay after Host publication succeeded")
	}
}

func TestConfigurePeerInfrastructureRejectsDisposedNode(t *testing.T) {
	relay := newTestPeerID(t)
	node := &MobileNode{nodeDisposed: true}
	if err := node.ConfigurePeerInfrastructure(
		peerAddressJSON(t, "/ip4/192.0.2.1/tcp/31003/p2p/"+relay.String()),
		`[]`,
		1,
	); err == nil {
		t.Fatal("disposed MobileNode accepted infrastructure configuration")
	}
}

func TestConfigurePeerInfrastructureRejectsAfterEarlierHostLifecycle(t *testing.T) {
	relay := newTestPeerID(t)
	node := &MobileNode{hostLifecycleEverStarted: true}
	if err := node.ConfigurePeerInfrastructure(
		peerAddressJSON(t, "/ip4/192.0.2.1/tcp/31003/p2p/"+relay.String()),
		`[]`,
		1,
	); err == nil {
		t.Fatal("MobileNode accepted infrastructure after an earlier Host lifecycle")
	}
}

func TestPeerInfrastructureSnapshotReportsLegacyFallbackWhenUnconfigured(t *testing.T) {
	config, explicit, err := (&MobileNode{}).peerInfrastructureSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if explicit {
		t.Fatal("unconfigured MobileNode reported explicit infrastructure")
	}
	if len(config.relayPool) != 1 || config.desiredRelayReservations != 1 {
		t.Fatalf("legacy fallback snapshot = %+v", config)
	}
}

func TestPeerInfrastructureSnapshotIsImmutableAndSurvivesStopBoundary(t *testing.T) {
	node := &MobileNode{}
	relay := newTestPeerID(t)
	payload := peerAddressJSON(t, "/ip4/192.0.2.1/tcp/31003/p2p/"+relay.String())
	if err := node.ConfigurePeerInfrastructure(payload, `[]`, 1); err != nil {
		t.Fatal(err)
	}

	first, explicit, err := node.peerInfrastructureSnapshot()
	if err != nil || !explicit {
		t.Fatalf("first snapshot = %+v, %v, %v", first, explicit, err)
	}
	first.relayPool[0].Addrs[0] = ma.StringCast("/ip4/203.0.113.9/tcp/1")

	second, explicit, err := node.peerInfrastructureSnapshot()
	if err != nil || !explicit {
		t.Fatalf("second snapshot = %+v, %v, %v", second, explicit, err)
	}
	if got := second.relayPool[0].Addrs[0].String(); got != "/ip4/192.0.2.1/tcp/31003" {
		t.Fatalf("stored infrastructure mutated through snapshot: %s", got)
	}

	// Stop does not own infrastructure configuration. A later Host lifecycle
	// must consume the same immutable pool rather than reverting to fallback.
	node.mu.Lock()
	node.hostInstanceID = ""
	node.mu.Unlock()
	third, explicit, err := node.peerInfrastructureSnapshot()
	if err != nil || !explicit || !peerInfrastructureConfigEqual(second, third) {
		t.Fatalf("configuration did not survive lifecycle boundary: %+v, %v, %v", third, explicit, err)
	}
}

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

	foundDesired := false
	foundMinCandidate := false
	foundBackoff := false
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || selectorName(call.Fun) != "EnableAutoRelayWithStaticRelays" || len(call.Args) < 2 {
			return true
		}
		if selectorName(call.Args[0]) != "relayPool" {
			return true
		}
		for _, option := range call.Args[1:] {
			optionCall, ok := option.(*ast.CallExpr)
			if !ok || len(optionCall.Args) != 1 {
				continue
			}
			switch selectorName(optionCall.Fun) {
			case "WithNumRelays":
				foundDesired = selectorName(optionCall.Args[0]) == "desiredRelayReservations"
			case "WithMinCandidates":
				literal, ok := optionCall.Args[0].(*ast.BasicLit)
				foundMinCandidate = ok && literal.Value == "1"
			case "WithBackoff":
				backoff, ok := optionCall.Args[0].(*ast.BinaryExpr)
				if !ok || backoff.Op != token.MUL {
					continue
				}
				seconds, ok := backoff.X.(*ast.BasicLit)
				foundBackoff = ok && seconds.Value == "30" && selectorName(backoff.Y) == "Second"
			}
		}
		return false
	})
	if !foundDesired {
		t.Fatal("StartHost must pass WithNumRelays(desiredRelayReservations) after the static relay pool")
	}
	if !foundMinCandidate {
		t.Fatal("StartHost must not wait for every static relay before establishing the first reservation")
	}
	if !foundBackoff {
		t.Fatal("StartHost must set autorelay.WithBackoff(30*time.Second) so a failed static relay can be retried without restarting the Host")
	}
}

func selectorName(expression ast.Expr) string {
	selector, ok := expression.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	return selector.Sel.Name
}

func peerAddressJSON(t *testing.T, addresses ...string) string {
	t.Helper()
	payload, err := json.Marshal(addresses)
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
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
