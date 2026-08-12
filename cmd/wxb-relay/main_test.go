package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	ma "github.com/multiformats/go-multiaddr"
)

func TestLoadOrCreateIdentityPersistsPeerID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.key")

	first, err := loadOrCreateIdentity(path)
	if err != nil {
		t.Fatalf("create identity: %v", err)
	}
	firstID, err := peer.IDFromPrivateKey(first)
	if err != nil {
		t.Fatalf("derive first peer ID: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat identity: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("identity permissions = %o, want 600", info.Mode().Perm())
	}

	second, err := loadOrCreateIdentity(path)
	if err != nil {
		t.Fatalf("reload identity: %v", err)
	}
	secondID, err := peer.IDFromPrivateKey(second)
	if err != nil {
		t.Fatalf("derive second peer ID: %v", err)
	}
	if secondID != firstID {
		t.Fatalf("reloaded peer ID = %s, want %s", secondID, firstID)
	}
}

func TestLoadOrCreateIdentityRejectsRelativePath(t *testing.T) {
	if _, err := loadOrCreateIdentity("identity.key"); err == nil {
		t.Fatal("relative identity path accepted")
	}
}

func TestLoadOrCreateIdentityRejectsUnsafePermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not preserve Unix identity-file permission bits")
	}
	path := filepath.Join(t.TempDir(), "identity.key")
	if err := os.WriteFile(path, []byte("not-a-key"), 0o644); err != nil {
		t.Fatalf("write identity fixture: %v", err)
	}
	if _, err := loadOrCreateIdentity(path); err == nil {
		t.Fatal("identity with group/world permissions accepted")
	}
}

func TestLoadOrCreateIdentityRejectsInvalidKeyWithoutOverwrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.key")
	const invalid = "not-a-key"
	if err := os.WriteFile(path, []byte(invalid), 0o600); err != nil {
		t.Fatalf("write identity fixture: %v", err)
	}
	if _, err := loadOrCreateIdentity(path); err == nil {
		t.Fatal("invalid identity accepted")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read rejected identity: %v", err)
	}
	if string(got) != invalid {
		t.Fatalf("invalid identity was overwritten: %q", got)
	}
}

func TestRelayResources(t *testing.T) {
	resources := relayResources()
	if resources.ReservationTTL != time.Hour || resources.MaxReservations != 64 ||
		resources.MaxCircuits != 8 || resources.BufferSize != 32<<10 ||
		resources.MaxReservationsPerPeer != 1 || resources.MaxReservationsPerIP != 8 ||
		resources.MaxReservationsPerASN != 32 || resources.Limit == nil ||
		resources.Limit.Duration != 30*time.Minute || resources.Limit.Data != 64<<20 {
		t.Fatalf("unexpected relay resources: %+v", resources)
	}
}

func TestRelayReservationAndBusinessStream(t *testing.T) {
	identity, err := loadOrCreateIdentity(filepath.Join(t.TempDir(), "identity.key"))
	if err != nil {
		t.Fatalf("create relay identity: %v", err)
	}
	relayHost, relayService, err := newRelay(identity, 0, "127.0.0.1")
	if err != nil {
		t.Fatalf("create relay: %v", err)
	}
	t.Cleanup(func() {
		_ = relayService.Close()
		_ = relayHost.Close()
	})

	relayAddress := directRelayAddress(t, relayHost)
	assertRelayReservationAndBusinessStream(t, relayAddress)
}

func TestRemoteRelayAcceptance(t *testing.T) {
	address := os.Getenv("WXB_RELAY_ACCEPTANCE_ADDR")
	if address == "" {
		t.Skip("WXB_RELAY_ACCEPTANCE_ADDR is not set")
	}
	relayAddress, err := ma.NewMultiaddr(address)
	if err != nil {
		t.Fatalf("parse WXB_RELAY_ACCEPTANCE_ADDR: %v", err)
	}
	assertRelayReservationAndBusinessStream(t, relayAddress)
}

func assertRelayReservationAndBusinessStream(t *testing.T, relayAddress ma.Multiaddr) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	relayInfo, err := peer.AddrInfoFromP2pAddr(relayAddress)
	if err != nil {
		t.Fatalf("parse relay address: %v", err)
	}
	target := newRelayTestClient(t)
	dialer := newRelayTestClient(t)
	if err := target.Connect(ctx, *relayInfo); err != nil {
		t.Fatalf("target connect relay: %v", err)
	}
	if err := dialer.Connect(ctx, *relayInfo); err != nil {
		t.Fatalf("dialer connect relay: %v", err)
	}
	if _, err := client.Reserve(ctx, target, *relayInfo); err != nil {
		t.Fatalf("reserve relay slot: %v", err)
	}

	const protocolID protocol.ID = "/wxb/relay/acceptance/1.0.0"
	handlerResult := make(chan error, 1)
	target.SetStreamHandler(protocolID, func(stream network.Stream) {
		defer stream.Close()
		request := make([]byte, len("relay-ping"))
		if _, err := io.ReadFull(stream, request); err != nil {
			handlerResult <- fmt.Errorf("read request: %w", err)
			return
		}
		if string(request) != "relay-ping" {
			handlerResult <- fmt.Errorf("request = %q", request)
			return
		}
		_, err := stream.Write([]byte("relay-pong"))
		handlerResult <- err
	})

	circuitAddress := relayAddress.Encapsulate(ma.StringCast("/p2p-circuit/p2p/" + target.ID().String()))
	if err := dialer.Connect(ctx, peer.AddrInfo{ID: target.ID(), Addrs: []ma.Multiaddr{circuitAddress}}); err != nil {
		t.Fatalf("connect target through relay: %v", err)
	}
	stream, err := dialer.NewStream(network.WithAllowLimitedConn(ctx, "relay-acceptance"), target.ID(), protocolID)
	if err != nil {
		t.Fatalf("open relayed business stream: %v", err)
	}
	defer stream.Close()
	if !stream.Conn().Stat().Limited {
		t.Fatalf("business stream is not relayed: %s", stream.Conn().RemoteMultiaddr())
	}
	if _, err := stream.Write([]byte("relay-ping")); err != nil {
		t.Fatalf("write relayed request: %v", err)
	}
	response := make([]byte, len("relay-pong"))
	if _, err := io.ReadFull(stream, response); err != nil {
		t.Fatalf("read relayed response: %v", err)
	}
	if string(response) != "relay-pong" {
		t.Fatalf("response = %q", response)
	}
	select {
	case err := <-handlerResult:
		if err != nil {
			t.Fatalf("target handler: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("target handler did not complete")
	}
}

func newRelayTestClient(t *testing.T) host.Host {
	t.Helper()
	clientHost, err := libp2p.New(libp2p.NoListenAddrs, libp2p.EnableRelay())
	if err != nil {
		t.Fatalf("create relay test client: %v", err)
	}
	t.Cleanup(func() { _ = clientHost.Close() })
	return clientHost
}

func directRelayAddress(t *testing.T, relayHost host.Host) ma.Multiaddr {
	t.Helper()
	for _, address := range relayHost.Addrs() {
		if _, err := address.ValueForProtocol(ma.P_TCP); err == nil {
			return address.Encapsulate(ma.StringCast("/p2p/" + relayHost.ID().String()))
		}
	}
	t.Fatal("relay has no TCP address")
	return nil
}
