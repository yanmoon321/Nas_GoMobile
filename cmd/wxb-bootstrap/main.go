package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/crypto"
	cryptopb "github.com/libp2p/go-libp2p/core/crypto/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/protocol"
)

const (
	defaultPort              = 31004
	privateDHTProtocolPrefix = protocol.ID("/wxb")
	privateDHTProtocol       = "/wxb/kad/1.0.0"
)

type bootstrapServer struct {
	host host.Host
	dht  *dht.IpfsDHT
	done chan error
}

func syncIdentityDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open identity directory: %w", err)
	}
	syncErr := directory.Sync()
	closeErr := directory.Close()
	if syncErr != nil {
		syncErr = fmt.Errorf("sync identity directory: %w", syncErr)
	}
	if closeErr != nil {
		closeErr = fmt.Errorf("close identity directory: %w", closeErr)
	}
	return errors.Join(syncErr, closeErr)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("wxb-bootstrap", flag.ContinueOnError)
	identityPath := flags.String("identity", "", "absolute path to the persistent Ed25519 identity")
	port := flags.Int("port", defaultPort, "TCP and QUIC listen port")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	if *port < 1 || *port > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}

	identity, err := loadOrCreateIdentity(*identityPath)
	if err != nil {
		return err
	}
	server, err := startBootstrap(ctx, identity, *port, "0.0.0.0")
	if err != nil {
		return err
	}
	log.Printf(
		"wxb-bootstrap started peer_id=%s port=%d transports=tcp,quic-v1 protocol=%s",
		server.host.ID(), *port, privateDHTProtocol,
	)
	return <-server.done
}

func startBootstrap(ctx context.Context, identity crypto.PrivKey, port int, bindIP string) (*bootstrapServer, error) {
	bootstrapHost, err := libp2p.New(
		libp2p.Identity(identity),
		libp2p.ListenAddrStrings(
			fmt.Sprintf("/ip4/%s/tcp/%d", bindIP, port),
			fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", bindIP, port),
		),
		libp2p.DisableRelay(),
	)
	if err != nil {
		return nil, fmt.Errorf("create bootstrap host: %w", err)
	}
	privateDHT, err := dht.New(
		ctx,
		bootstrapHost,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeServer),
	)
	if err != nil {
		_ = bootstrapHost.Close()
		return nil, fmt.Errorf("create private DHT: %w", err)
	}
	if err := privateDHT.Bootstrap(ctx); err != nil {
		_ = privateDHT.Close()
		_ = bootstrapHost.Close()
		return nil, fmt.Errorf("bootstrap private DHT: %w", err)
	}

	server := &bootstrapServer{
		host: bootstrapHost,
		dht:  privateDHT,
		done: make(chan error, 1),
	}
	go func() {
		<-ctx.Done()
		server.done <- errors.Join(privateDHT.Close(), bootstrapHost.Close())
		close(server.done)
	}()
	return server, nil
}

func loadOrCreateIdentity(path string) (crypto.PrivKey, error) {
	return loadOrCreateIdentityWithDirectorySync(path, syncIdentityDirectory)
}

func loadOrCreateIdentityWithDirectorySync(path string, syncDirectory func(string) error) (crypto.PrivKey, error) {
	if path == "" || !filepath.IsAbs(path) {
		return nil, fmt.Errorf("identity path must be absolute")
	}
	if identity, err := loadIdentity(path); err == nil || !errors.Is(err, os.ErrNotExist) {
		return identity, err
	}

	identity, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate identity: %w", err)
	}
	data, err := crypto.MarshalPrivateKey(identity)
	if err != nil {
		return nil, fmt.Errorf("encode identity: %w", err)
	}

	temporary, err := os.CreateTemp(filepath.Dir(path), ".wxb-bootstrap-identity-*")
	if err != nil {
		return nil, fmt.Errorf("create temporary identity: %w", err)
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return nil, fmt.Errorf("secure temporary identity permissions: %w", err)
	}
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		return nil, fmt.Errorf("write temporary identity: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return nil, fmt.Errorf("sync temporary identity: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return nil, fmt.Errorf("close temporary identity: %w", err)
	}
	if err := os.Link(temporaryPath, path); errors.Is(err, os.ErrExist) {
		return loadIdentity(path)
	} else if err != nil {
		return nil, fmt.Errorf("publish identity atomically: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return nil, fmt.Errorf("persist identity directory: %w", err)
	}
	return identity, nil
}

func loadIdentity(path string) (crypto.PrivKey, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("inspect identity: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("identity path must be a regular file")
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		return nil, fmt.Errorf("identity file permissions must be 0600, got %04o", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read identity: %w", err)
	}
	identity, err := crypto.UnmarshalPrivateKey(data)
	if err != nil {
		return nil, fmt.Errorf("decode identity: %w", err)
	}
	if identity.Type() != cryptopb.KeyType_Ed25519 {
		return nil, fmt.Errorf("identity key must be Ed25519")
	}
	return identity, nil
}
