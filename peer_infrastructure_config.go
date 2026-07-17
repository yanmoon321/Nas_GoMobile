package nasapp

import (
	"fmt"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

const maxDesiredRelayReservations = 2

type peerInfrastructureConfig struct {
	relayPool                []peer.AddrInfo
	bootstrapPool            []peer.AddrInfo
	desiredRelayReservations int
}

func defaultPeerInfrastructureConfig() (peerInfrastructureConfig, error) {
	return newPeerInfrastructureConfig([]peer.AddrInfo{getDefaultRelayAddrInfo()}, nil)
}

func newPeerInfrastructureConfig(relays, bootstraps []peer.AddrInfo) (peerInfrastructureConfig, error) {
	relayPool, err := normalizePeerPool("relay", relays, false)
	if err != nil {
		return peerInfrastructureConfig{}, err
	}
	bootstrapPool, err := normalizePeerPool("bootstrap", bootstraps, true)
	if err != nil {
		return peerInfrastructureConfig{}, err
	}

	desired := len(relayPool)
	if desired > maxDesiredRelayReservations {
		desired = maxDesiredRelayReservations
	}
	return peerInfrastructureConfig{
		relayPool:                relayPool,
		bootstrapPool:            bootstrapPool,
		desiredRelayReservations: desired,
	}, nil
}

func normalizePeerPool(role string, peers []peer.AddrInfo, allowEmpty bool) ([]peer.AddrInfo, error) {
	if len(peers) == 0 {
		if allowEmpty {
			return nil, nil
		}
		return nil, fmt.Errorf("%s pool is empty", role)
	}

	result := make([]peer.AddrInfo, 0, len(peers))
	indexByPeer := make(map[peer.ID]int, len(peers))
	for i, info := range peers {
		if info.ID == "" {
			return nil, fmt.Errorf("%s pool entry %d has empty peer ID", role, i)
		}
		if _, err := peer.IDFromBytes([]byte(info.ID)); err != nil {
			return nil, fmt.Errorf("%s pool entry %d has invalid peer ID: %w", role, i, err)
		}
		clonedAddrs, err := clonePeerAddrs(role, info.ID, info.Addrs)
		if err != nil {
			return nil, err
		}

		if index, ok := indexByPeer[info.ID]; ok {
			merged := append(append([]ma.Multiaddr(nil), result[index].Addrs...), clonedAddrs...)
			result[index].Addrs = ma.Unique(merged)
			continue
		}

		indexByPeer[info.ID] = len(result)
		result = append(result, peer.AddrInfo{
			ID:    info.ID,
			Addrs: ma.Unique(clonedAddrs),
		})
	}
	return result, nil
}

func clonePeerAddrs(role string, id peer.ID, addrs []ma.Multiaddr) ([]ma.Multiaddr, error) {
	if len(addrs) == 0 {
		return nil, fmt.Errorf("%s pool peer %s has no addresses", role, id)
	}
	cloned := make([]ma.Multiaddr, 0, len(addrs))
	for i, addr := range addrs {
		if len(addr) == 0 {
			return nil, fmt.Errorf("%s pool peer %s address %d is empty", role, id, i)
		}
		copyAddr, err := ma.NewMultiaddrBytes(addr.Bytes())
		if err != nil {
			return nil, fmt.Errorf("%s pool peer %s address %d is invalid: %w", role, id, i, err)
		}
		cloned = append(cloned, copyAddr)
	}
	return cloned, nil
}
