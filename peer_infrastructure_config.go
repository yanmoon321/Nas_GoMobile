package nasapp

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

const (
	maxDesiredRelayReservations         = 2
	maxPeerInfrastructureJSONBytes      = 64 * 1024
	maxPeerInfrastructureAddressEntries = 64
	maxPeerInfrastructureDistinctPeers  = 16
	maxPeerInfrastructureMultiaddrBytes = 2048
)

type peerInfrastructureConfig struct {
	relayPool                []peer.AddrInfo
	bootstrapPool            []peer.AddrInfo
	desiredRelayReservations int
}

func defaultPeerInfrastructureConfig() (peerInfrastructureConfig, error) {
	return newPeerInfrastructureConfig([]peer.AddrInfo{getDefaultRelayAddrInfo()}, nil)
}

// ConfigurePeerInfrastructure installs the process-level relay and bootstrap
// candidates before the first Host lifecycle. The JSON boundary keeps the
// gomobile API stable while validation remains owned by Go.
func (n *MobileNode) ConfigurePeerInfrastructure(
	relayAddrsJSON string,
	bootstrapAddrsJSON string,
	desiredRelayReservations int64,
) error {
	if n == nil {
		return fmt.Errorf("mobile node unavailable")
	}
	if len(relayAddrsJSON)+len(bootstrapAddrsJSON) > maxPeerInfrastructureJSONBytes {
		return fmt.Errorf("peer infrastructure payload exceeds %d bytes", maxPeerInfrastructureJSONBytes)
	}
	if desiredRelayReservations < 1 || desiredRelayReservations > maxDesiredRelayReservations {
		return fmt.Errorf("desired relay reservations must be between 1 and %d", maxDesiredRelayReservations)
	}

	relays, err := parsePeerInfrastructurePool("relay", relayAddrsJSON)
	if err != nil {
		return err
	}
	bootstraps, err := parsePeerInfrastructurePool("bootstrap", bootstrapAddrsJSON)
	if err != nil {
		return err
	}
	config, err := newPeerInfrastructureConfig(relays, bootstraps)
	if err != nil {
		return fmt.Errorf("configure peer infrastructure: %w", err)
	}
	if int(desiredRelayReservations) > len(config.relayPool) {
		return fmt.Errorf("desired relay reservations %d exceed %d distinct relay peers", desiredRelayReservations, len(config.relayPool))
	}
	config.desiredRelayReservations = int(desiredRelayReservations)

	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()
	n.mu.RLock()
	hostPublished := n.h != nil || n.hostInstanceID != "" || n.identifyRuntime != nil || n.privateDHTRuntime != nil
	hostLifecycleEverStarted := n.hostLifecycleEverStarted
	nodeUnavailable := n.nodeDisposing || n.nodeDisposed
	n.mu.RUnlock()
	if nodeUnavailable {
		return fmt.Errorf("mobile node is disposing or disposed")
	}
	if hostPublished || hostLifecycleEverStarted {
		return fmt.Errorf("peer infrastructure must be configured before the first Host lifecycle")
	}
	if n.peerInfrastructureConfigured {
		if peerInfrastructureConfigEqual(n.peerInfrastructure, config) {
			return nil
		}
		return fmt.Errorf("peer infrastructure is already configured")
	}
	n.peerInfrastructure = clonePeerInfrastructureConfig(config)
	n.peerInfrastructureConfigured = true
	return nil
}

func parsePeerInfrastructurePool(role, payload string) ([]peer.AddrInfo, error) {
	trimmed := strings.TrimSpace(payload)
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
		return nil, fmt.Errorf("%s pool must be a JSON string array", role)
	}
	var addresses []string
	if err := json.Unmarshal([]byte(trimmed), &addresses); err != nil {
		return nil, fmt.Errorf("decode %s pool: %w", role, err)
	}
	if len(addresses) > maxPeerInfrastructureAddressEntries {
		return nil, fmt.Errorf("%s pool exceeds %d address entries", role, maxPeerInfrastructureAddressEntries)
	}

	infos := make([]peer.AddrInfo, 0, len(addresses))
	distinctPeers := make(map[peer.ID]struct{})
	for i, raw := range addresses {
		if raw == "" || len(raw) > maxPeerInfrastructureMultiaddrBytes {
			return nil, fmt.Errorf("%s pool address %d has invalid size", role, i)
		}
		addr, err := ma.NewMultiaddr(raw)
		if err != nil {
			return nil, fmt.Errorf("%s pool address %d is invalid: %w", role, i, err)
		}
		info, err := peer.AddrInfoFromP2pAddr(addr)
		if err != nil {
			return nil, fmt.Errorf("%s pool address %d must end with /p2p/<peerId>: %w", role, i, err)
		}
		distinctPeers[info.ID] = struct{}{}
		if len(distinctPeers) > maxPeerInfrastructureDistinctPeers {
			return nil, fmt.Errorf("%s pool exceeds %d distinct peers", role, maxPeerInfrastructureDistinctPeers)
		}
		infos = append(infos, *info)
	}
	return infos, nil
}

// peerInfrastructureSnapshot returns a deep copy so callers cannot mutate the
// configuration retained across Stop/StartHost lifecycles.
func (n *MobileNode) peerInfrastructureSnapshot() (peerInfrastructureConfig, bool, error) {
	if n == nil {
		return peerInfrastructureConfig{}, false, fmt.Errorf("mobile node unavailable")
	}
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()
	return n.peerInfrastructureSnapshotLocked()
}

func (n *MobileNode) peerInfrastructureSnapshotLocked() (peerInfrastructureConfig, bool, error) {
	if n.peerInfrastructureConfigured {
		return clonePeerInfrastructureConfig(n.peerInfrastructure), true, nil
	}
	config, err := defaultPeerInfrastructureConfig()
	if err != nil {
		return peerInfrastructureConfig{}, false, err
	}
	return clonePeerInfrastructureConfig(config), false, nil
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

func clonePeerInfrastructureConfig(config peerInfrastructureConfig) peerInfrastructureConfig {
	return peerInfrastructureConfig{
		relayPool:                clonePeerPool(config.relayPool),
		bootstrapPool:            clonePeerPool(config.bootstrapPool),
		desiredRelayReservations: config.desiredRelayReservations,
	}
}

func clonePeerPool(pool []peer.AddrInfo) []peer.AddrInfo {
	if len(pool) == 0 {
		return nil
	}
	cloned := make([]peer.AddrInfo, len(pool))
	for i, info := range pool {
		cloned[i].ID = info.ID
		cloned[i].Addrs = make([]ma.Multiaddr, len(info.Addrs))
		for j, addr := range info.Addrs {
			cloned[i].Addrs[j] = append(ma.Multiaddr(nil), addr...)
		}
	}
	return cloned
}

func peerInfrastructureConfigEqual(a, b peerInfrastructureConfig) bool {
	if a.desiredRelayReservations != b.desiredRelayReservations {
		return false
	}
	return peerPoolsEqual(a.relayPool, b.relayPool) && peerPoolsEqual(a.bootstrapPool, b.bootstrapPool)
}

func peerInfrastructureFingerprint(config peerInfrastructureConfig) (string, error) {
	canonicalPool := func(role string, pool []peer.AddrInfo) ([]string, error) {
		addresses := make([]string, 0)
		for _, info := range pool {
			p2pAddrs, err := peer.AddrInfoToP2pAddrs(&info)
			if err != nil {
				return nil, fmt.Errorf("encode %s peer %s: %w", role, info.ID, err)
			}
			for _, addr := range p2pAddrs {
				addresses = append(addresses, addr.String())
			}
		}
		sort.Strings(addresses)
		return addresses, nil
	}
	relays, err := canonicalPool("relay", config.relayPool)
	if err != nil {
		return "", err
	}
	bootstraps, err := canonicalPool("bootstrap", config.bootstrapPool)
	if err != nil {
		return "", err
	}
	canonical := "v1\nrelay\n" + strings.Join(relays, "\n") +
		"\nbootstrap\n" + strings.Join(bootstraps, "\n") +
		fmt.Sprintf("\ndesired\n%d", config.desiredRelayReservations)
	sum := sha256.Sum256([]byte(canonical))
	return fmt.Sprintf("%x", sum[:]), nil
}

func peerPoolsEqual(a, b []peer.AddrInfo) bool {
	if len(a) != len(b) {
		return false
	}
	toSet := func(pool []peer.AddrInfo) map[peer.ID]map[string]struct{} {
		result := make(map[peer.ID]map[string]struct{}, len(pool))
		for _, info := range pool {
			addresses := make(map[string]struct{}, len(info.Addrs))
			for _, addr := range info.Addrs {
				addresses[string(addr.Bytes())] = struct{}{}
			}
			result[info.ID] = addresses
		}
		return result
	}
	left, right := toSet(a), toSet(b)
	for id, addresses := range left {
		other, ok := right[id]
		if !ok || len(addresses) != len(other) {
			return false
		}
		for address := range addresses {
			if _, ok := other[address]; !ok {
				return false
			}
		}
	}
	return true
}
