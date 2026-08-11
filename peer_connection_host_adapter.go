package nasapp

import (
	"context"
	"errors"
	"sync"

	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

var errPeerConnectionHostAdapterInvalid = errors.New("peer connection host adapter request is invalid")

const peerConnectionProtectionTagPrefix = "wxb-registry-"

// peerConnectionHost is the smallest Host surface needed by the Registry.
// Keeping Network out of this interface makes peer-wide ClosePeer impossible.
type peerConnectionHost interface {
	Connect(context.Context, peer.AddrInfo) error
	ConnManager() connmgr.ConnManager
}

type hostPeerConnectionDialer struct {
	host    peerConnectionHost
	manager connmgr.ConnManager
}

func newHostPeerConnectionDialer(host peerConnectionHost) (*hostPeerConnectionDialer, error) {
	if isNilResolverDependency(host) {
		return nil, errPeerConnectionHostAdapterInvalid
	}
	manager := host.ConnManager()
	if isNilResolverDependency(manager) {
		return nil, errPeerConnectionHostAdapterInvalid
	}
	return &hostPeerConnectionDialer{host: host, manager: manager}, nil
}

func (d *hostPeerConnectionDialer) connect(ctx context.Context, dialSet resolvedDialSet) (peerConnectionTransportLease, error) {
	if d == nil || ctx == nil || isNilResolverDependency(d.host) || isNilResolverDependency(d.manager) {
		return nil, errPeerConnectionHostAdapterInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := peer.IDFromBytes([]byte(dialSet.peerID)); err != nil {
		return nil, errPeerConnectionHostAdapterInvalid
	}
	addrs, err := registryEphemeralDialAddrs(dialSet)
	if err != nil {
		return nil, err
	}
	tagID, err := newPeerConnectionLeaseID()
	if err != nil {
		return nil, err
	}
	tag := peerConnectionProtectionTagPrefix + tagID

	// Protect before Connect closes the small trim window between a successful
	// dial (or reuse) and handing the transport lease back to the Registry.
	d.manager.Protect(dialSet.peerID, tag)
	dialCtx := network.WithDialPeerAddrs(ctx, addrs)
	if err := d.host.Connect(dialCtx, peer.AddrInfo{ID: dialSet.peerID}); err != nil {
		d.manager.Unprotect(dialSet.peerID, tag)
		return nil, err
	}
	return &hostPeerConnectionTransportLease{manager: d.manager, target: dialSet.peerID, tag: tag}, nil
}

func registryEphemeralDialAddrs(dialSet resolvedDialSet) ([]ma.Multiaddr, error) {
	if len(dialSet.candidates) == 0 {
		return nil, errPeerConnectionHostAdapterInvalid
	}
	result := make([]ma.Multiaddr, 0, len(dialSet.candidates))
	seen := make(map[string]struct{}, len(dialSet.candidates))
	for _, candidate := range dialSet.candidates {
		if candidate.addr == nil || !isPeerResolverSource(candidate.source) {
			return nil, errPeerConnectionHostAdapterInvalid
		}
		key := string(candidate.addr.Bytes())
		if _, exists := seen[key]; exists {
			return nil, errPeerConnectionHostAdapterInvalid
		}
		copyAddr, err := ma.NewMultiaddrBytes(candidate.addr.Bytes())
		if err != nil {
			return nil, errPeerConnectionHostAdapterInvalid
		}
		seen[key] = struct{}{}
		result = append(result, copyAddr)
	}
	return result, nil
}

type hostPeerConnectionTransportLease struct {
	manager connmgr.ConnManager
	target  peer.ID
	tag     string
	once    sync.Once
}

func (l *hostPeerConnectionTransportLease) release() error {
	if l == nil {
		return nil
	}
	l.once.Do(func() {
		l.manager.Unprotect(l.target, l.tag)
	})
	return nil
}
