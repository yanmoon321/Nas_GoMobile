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
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	cryptopb "github.com/libp2p/go-libp2p/core/crypto/pb"
	"github.com/libp2p/go-libp2p/core/host"
	relayv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
)

const defaultPort = 31003

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("wxb-relay", flag.ContinueOnError)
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
	relayHost, relayService, err := newRelay(identity, *port, "0.0.0.0")
	if err != nil {
		return err
	}

	resources := relayResources()
	log.Printf(
		"wxb-relay started peer_id=%s port=%d transports=tcp,quic-v1 limits=reservations:%d,circuits_per_peer:%d,reservation_ttl:%s,circuit_duration:%s,data_each_direction:%dMiB",
		relayHost.ID(), *port, resources.MaxReservations, resources.MaxCircuits,
		resources.ReservationTTL, resources.Limit.Duration, resources.Limit.Data>>20,
	)
	<-ctx.Done()
	log.Printf("wxb-relay stopping")
	return errors.Join(relayService.Close(), relayHost.Close())
}

func newRelay(identity crypto.PrivKey, port int, bindIP string) (host.Host, *relayv2.Relay, error) {
	relayHost, err := libp2p.New(
		libp2p.Identity(identity),
		libp2p.ListenAddrStrings(
			fmt.Sprintf("/ip4/%s/tcp/%d", bindIP, port),
			fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", bindIP, port),
		),
		libp2p.DisableRelay(),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("create relay host: %w", err)
	}
	relayService, err := relayv2.New(relayHost, relayv2.WithResources(relayResources()))
	if err != nil {
		_ = relayHost.Close()
		return nil, nil, fmt.Errorf("create circuit relay service: %w", err)
	}
	return relayHost, relayService, nil
}

func relayResources() relayv2.Resources {
	return relayv2.Resources{
		Limit: &relayv2.RelayLimit{
			Duration: 30 * time.Minute,
			Data:     64 << 20,
		},
		ReservationTTL:         time.Hour,
		MaxReservations:        64,
		MaxCircuits:            8,
		BufferSize:             32 << 10,
		MaxReservationsPerPeer: 1,
		MaxReservationsPerIP:   8,
		MaxReservationsPerASN:  32,
	}
}

func loadOrCreateIdentity(path string) (crypto.PrivKey, error) {
	if path == "" || !filepath.IsAbs(path) {
		return nil, fmt.Errorf("identity path must be absolute")
	}

	info, err := os.Lstat(path)
	if err == nil {
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("identity path must be a regular file")
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			return nil, fmt.Errorf("identity file permissions must be 0600, got %04o", info.Mode().Perm())
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return nil, fmt.Errorf("read identity: %w", readErr)
		}
		identity, unmarshalErr := crypto.UnmarshalPrivateKey(data)
		if unmarshalErr != nil {
			return nil, fmt.Errorf("decode identity: %w", unmarshalErr)
		}
		if identity.Type() != cryptopb.KeyType_Ed25519 {
			return nil, fmt.Errorf("identity key must be Ed25519")
		}
		return identity, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect identity: %w", err)
	}

	identity, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate identity: %w", err)
	}
	data, err := crypto.MarshalPrivateKey(identity)
	if err != nil {
		return nil, fmt.Errorf("encode identity: %w", err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return loadOrCreateIdentity(path)
	}
	if err != nil {
		return nil, fmt.Errorf("create identity: %w", err)
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(path)
		}
	}()
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("secure identity permissions: %w", err)
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("write identity: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("sync identity: %w", err)
	}
	if err := file.Close(); err != nil {
		return nil, fmt.Errorf("close identity: %w", err)
	}
	keep = true
	return identity, nil
}
