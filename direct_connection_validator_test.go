package nasapp

import (
	"context"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestDirectConnectionValidatorUsesSelectedConnection(t *testing.T) {
	local, err := libp2p.New()
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()

	remote, err := libp2p.New()
	if err != nil {
		t.Fatal(err)
	}

	if err := local.Connect(context.Background(), peer.AddrInfo{
		ID:    remote.ID(),
		Addrs: remote.Addrs(),
	}); err != nil {
		t.Fatal(err)
	}
	conns := local.Network().ConnsToPeer(remote.ID())
	if len(conns) == 0 {
		t.Fatal("expected a direct connection")
	}

	validator := newDirectConnectionValidator(2 * time.Second)
	if err := validator(context.Background(), conns[0]); err != nil {
		t.Fatalf("healthy direct validation failed: %v", err)
	}

	if err := remote.Close(); err != nil {
		t.Fatal(err)
	}
	if err := validator(context.Background(), conns[0]); err == nil {
		t.Fatal("expected validation to fail after the selected connection closed")
	}
}

func TestDirectConnectionValidatorRejectsConnectionWithoutPingHandler(t *testing.T) {
	local, err := libp2p.New()
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()

	remote, err := libp2p.New(libp2p.Ping(false))
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()

	if err := local.Connect(context.Background(), peer.AddrInfo{
		ID:    remote.ID(),
		Addrs: remote.Addrs(),
	}); err != nil {
		t.Fatal(err)
	}
	conns := local.Network().ConnsToPeer(remote.ID())
	if len(conns) == 0 {
		t.Fatal("expected a direct connection")
	}

	validator := newDirectConnectionValidator(2 * time.Second)
	if err := validator(context.Background(), conns[0]); err == nil {
		t.Fatal("expected validation to fail when the peer disables ping")
	}
}
