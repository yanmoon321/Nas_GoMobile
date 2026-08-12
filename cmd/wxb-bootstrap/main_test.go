package main

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	ma "github.com/multiformats/go-multiaddr"
	mh "github.com/multiformats/go-multihash"
)

func TestLoadOrCreateIdentityPersistsPeerID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.key")
	first, err := loadOrCreateIdentityWithDirectorySync(path, func(string) error { return nil })
	if err != nil {
		t.Fatalf("create identity: %v", err)
	}
	second, err := loadOrCreateIdentityWithDirectorySync(path, func(string) error { return nil })
	if err != nil {
		t.Fatalf("reload identity: %v", err)
	}
	firstID, _ := peer.IDFromPrivateKey(first)
	secondID, _ := peer.IDFromPrivateKey(second)
	if firstID == "" || secondID != firstID {
		t.Fatalf("persistent peer ID = %s then %s", firstID, secondID)
	}
}

func TestLoadOrCreateIdentitySyncsPublishedDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.key")
	wantErr := errors.New("directory sync failed")
	syncDirectory := func(directory string) error {
		if directory != filepath.Dir(path) {
			t.Fatalf("sync directory = %q, want %q", directory, filepath.Dir(path))
		}
		return wantErr
	}
	if _, err := loadOrCreateIdentityWithDirectorySync(path, syncDirectory); !errors.Is(err, wantErr) {
		t.Fatalf("create identity error = %v, want %v", err, wantErr)
	}
}

func TestLoadOrCreateIdentityConcurrentCallersSharePeerID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.key")
	const callers = 16
	ids := make(chan peer.ID, callers)
	errs := make(chan error, callers)
	var group sync.WaitGroup
	for range callers {
		group.Add(1)
		go func() {
			defer group.Done()
			identity, err := loadOrCreateIdentityWithDirectorySync(path, func(string) error { return nil })
			if err != nil {
				errs <- err
				return
			}
			id, err := peer.IDFromPrivateKey(identity)
			if err != nil {
				errs <- err
				return
			}
			ids <- id
		}()
	}
	group.Wait()
	close(ids)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent identity: %v", err)
	}
	var want peer.ID
	for id := range ids {
		if want == "" {
			want = id
		}
		if id != want {
			t.Fatalf("concurrent peer ID = %s, want %s", id, want)
		}
	}
	reloaded, err := loadOrCreateIdentityWithDirectorySync(path, func(string) error { return nil })
	if err != nil {
		t.Fatalf("reload final identity: %v", err)
	}
	got, _ := peer.IDFromPrivateKey(reloaded)
	if got != want {
		t.Fatalf("final peer ID = %s, want %s", got, want)
	}
}

func TestBootstrapServesPrivateDHTProviderDiscoveryAndClosesWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	identity, err := loadOrCreateIdentityWithDirectorySync(filepath.Join(t.TempDir(), "identity.key"), func(string) error { return nil })
	if err != nil {
		t.Fatalf("create bootstrap identity: %v", err)
	}
	server, err := startBootstrap(ctx, identity, 0, "127.0.0.1")
	if err != nil {
		t.Fatalf("start bootstrap: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		<-server.done
	})

	if !slices.Contains(server.host.Mux().Protocols(), protocol.ID("/wxb/kad/1.0.0")) {
		t.Fatalf("bootstrap protocols = %v", server.host.Mux().Protocols())
	}
	var hasTCP, hasQUIC bool
	for _, address := range server.host.Addrs() {
		for _, transport := range address.Protocols() {
			hasTCP = hasTCP || transport.Code == ma.P_TCP
			hasQUIC = hasQUIC || transport.Code == ma.P_QUIC_V1
		}
	}
	if !hasTCP || !hasQUIC {
		t.Fatalf("bootstrap addrs = %v, want TCP and QUIC-v1", server.host.Addrs())
	}
	bootstrapInfo := peer.AddrInfo{ID: server.host.ID(), Addrs: server.host.Addrs()}
	publisherHost, publisherDHT := newPrivateDHTClient(t, bootstrapInfo)
	finderHost, finderDHT := newPrivateDHTClient(t, bootstrapInfo)

	publishCtx, publishCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer publishCancel()
	connections := server.host.Network().ConnsToPeer(publisherHost.ID())
	if len(connections) == 0 {
		t.Fatal("bootstrap has no publisher connection")
	}
	provider, ok := server.host.(interface{ IDService() identify.IDService })
	if !ok {
		t.Fatal("bootstrap host does not expose Identify service")
	}
	select {
	case <-provider.IDService().IdentifyWait(connections[0]):
	case <-publishCtx.Done():
		t.Fatalf("publisher Identify did not complete: %v", publishCtx.Err())
	}
	if got := server.host.Peerstore().Addrs(publisherHost.ID()); len(got) == 0 {
		t.Fatal("bootstrap learned no publisher addresses after Identify")
	}

	key := providerKey(t, publisherHost.ID())
	if err := publisherDHT.Provide(publishCtx, key, true); err != nil {
		t.Fatalf("publish provider: %v", err)
	}
	if got := finderHost.Peerstore().Addrs(publisherHost.ID()); len(got) != 0 {
		t.Fatalf("finder was pre-seeded with target addresses: %v", got)
	}

	findCtx, findCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer findCancel()
	found := false
	for provider := range finderDHT.FindProvidersAsync(findCtx, key, 1) {
		if provider.ID == publisherHost.ID() && len(provider.Addrs) > 0 {
			found = true
		}
	}
	if !found {
		t.Fatal("finder did not discover provider by target PeerID")
	}

	listenAddrs := append([]ma.Multiaddr(nil), server.host.Addrs()...)
	cancel()
	select {
	case closeErr := <-server.done:
		if closeErr != nil {
			t.Fatalf("close bootstrap: %v", closeErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("bootstrap did not close after context cancellation")
	}
	probe, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("create shutdown probe: %v", err)
	}
	defer probe.Close()
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer probeCancel()
	if err := probe.Connect(probeCtx, peer.AddrInfo{ID: server.host.ID(), Addrs: listenAddrs}); err == nil {
		t.Fatal("bootstrap accepted connection after shutdown")
	}
}

func newPrivateDHTClient(t *testing.T, bootstrap peer.AddrInfo) (peerHost host.Host, instance *dht.IpfsDHT) {
	t.Helper()
	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("create DHT client host: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	instance, err = dht.New(context.Background(), host,
		dht.ProtocolPrefix(protocol.ID("/wxb")),
		dht.Mode(dht.ModeClient),
		dht.BootstrapPeers(bootstrap),
	)
	if err != nil {
		t.Fatalf("create DHT client: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close() })
	if err := host.Connect(context.Background(), bootstrap); err != nil {
		t.Fatalf("connect bootstrap: %v", err)
	}
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer readyCancel()
	if err := instance.Bootstrap(readyCtx); err != nil {
		t.Fatalf("bootstrap DHT client: %v", err)
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for instance.RoutingTable().Find(bootstrap.ID) != bootstrap.ID {
		select {
		case <-ticker.C:
		case <-readyCtx.Done():
			t.Fatalf("DHT client routing table not ready: %v", readyCtx.Err())
		}
	}
	return host, instance
}

func providerKey(t *testing.T, target peer.ID) cid.Cid {
	t.Helper()
	payload := append([]byte("wxb-peer-connectivity-v1\x00"), []byte(target)...)
	digest, err := mh.Sum(payload, mh.SHA2_256, -1)
	if err != nil {
		t.Fatalf("hash provider key: %v", err)
	}
	return cid.NewCidV1(cid.Raw, digest)
}
