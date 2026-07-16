package nasapp

import (
	"fmt"
	"sort"
	"time"

	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/record"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	"github.com/multiformats/go-multiaddr"
)

func listenOnAddrs(h host.Host, trace string, stage string, addrs []multiaddr.Multiaddr) {
	if h == nil || h.Network() == nil || len(addrs) == 0 {
		return
	}
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		if err := h.Network().Listen(addr); err != nil {
			logConnectTrace(trace, "%s: Listen 失败 addr=%s err=%v", stage, addr, err)
			continue
		}
		logConnectTrace(trace, "%s: Listen 成功 addr=%s", stage, addr)
	}
}

func repairMissingQUICBaseline(h host.Host, tcpPort int, udpPort int, trace string, desiredLocal []multiaddr.Multiaddr) {
	if h == nil || h.Network() == nil || len(desiredLocal) == 0 {
		return
	}

	currentState := getListenerTransportState(nil, h, tcpPort, udpPort)
	if currentState.HasQUIC() {
		return
	}

	logConnectTrace(
		trace,
		"listener repair quic baseline: trigger currentState=%s desired=%s listenAddrs=%s",
		currentState.DebugString(),
		formatMultiaddrs(desiredLocal),
		formatMultiaddrs(h.Network().ListenAddresses()),
	)

	if sw, ok := h.Network().(*swarm.Swarm); ok {
		visibleLocal := filterConcreteLANListenerAddrs(h.Network().ListenAddresses(), tcpPort, udpPort)
		if len(visibleLocal) > 0 {
			logConnectTrace(trace, "listener repair quic baseline: closing visible local listeners=%s", formatMultiaddrs(visibleLocal))
			sw.ListenClose(visibleLocal...)
			time.Sleep(150 * time.Millisecond)
		}
	}

	for attempt := 1; attempt <= quicListenerRestoreAttempts; attempt++ {
		currentState = getListenerTransportState(nil, h, tcpPort, udpPort)
		if currentState.HasQUIC() {
			break
		}
		if attempt > 1 {
			time.Sleep(quicListenerRestoreRetryDelay)
		}
		logConnectTrace(
			trace,
			"listener repair quic baseline: attempt=%d/%d currentState=%s desired=%s",
			attempt,
			quicListenerRestoreAttempts,
			currentState.DebugString(),
			formatMultiaddrs(desiredLocal),
		)
		if err := h.Network().Listen(desiredLocal...); err != nil {
			logConnectTrace(trace, "listener repair quic baseline: batch Listen 失败 desired=%s err=%v", formatMultiaddrs(desiredLocal), err)
		} else {
			logConnectTrace(trace, "listener repair quic baseline: batch Listen 成功 desired=%s", formatMultiaddrs(desiredLocal))
		}
	}

	logConnectTrace(
		trace,
		"listener repair quic baseline: done state=%s listenAddrs=%s",
		getListenerTransportState(nil, h, tcpPort, udpPort).DebugString(),
		formatMultiaddrs(h.Network().ListenAddresses()),
	)
}

func diffMultiaddrs(current []multiaddr.Multiaddr, previous []multiaddr.Multiaddr) (added []multiaddr.Multiaddr, removed []multiaddr.Multiaddr) {
	currentSet := make(map[string]multiaddr.Multiaddr, len(current))
	previousSet := make(map[string]multiaddr.Multiaddr, len(previous))

	for _, addr := range current {
		if addr != nil {
			currentSet[addr.String()] = addr
		}
	}
	for _, addr := range previous {
		if addr != nil {
			previousSet[addr.String()] = addr
		}
	}

	for key, addr := range currentSet {
		if _, ok := previousSet[key]; !ok {
			added = append(added, addr)
		}
	}
	for key, addr := range previousSet {
		if _, ok := currentSet[key]; !ok {
			removed = append(removed, addr)
		}
	}

	added = multiaddr.Unique(added)
	removed = multiaddr.Unique(removed)
	sort.Slice(added, func(i, j int) bool { return added[i].Compare(added[j]) < 0 })
	sort.Slice(removed, func(i, j int) bool { return removed[i].Compare(removed[j]) < 0 })
	return added, removed
}

// emitAdvertisedAddrUpdate publishes an authenticated address change when an
// Android network switch changes AddrsFactory output without changing wildcard
// listeners. The normal libp2p listener path emits this automatically; the
// manual refresh path must do the equivalent so Identify Push reaches peers.
func emitAdvertisedAddrUpdate(h host.Host, before []multiaddr.Multiaddr, after []multiaddr.Multiaddr) error {
	if h == nil {
		return fmt.Errorf("host unavailable")
	}
	added, removed := diffMultiaddrs(after, before)
	if len(added) == 0 && len(removed) == 0 {
		return nil
	}

	privateKey := h.Peerstore().PrivKey(h.ID())
	if privateKey == nil {
		return fmt.Errorf("local private key unavailable")
	}
	peerRecord := peer.PeerRecordFromAddrInfo(peer.AddrInfo{
		ID:    h.ID(),
		Addrs: multiaddr.Unique(after),
	})
	signedRecord, err := record.Seal(peerRecord, privateKey)
	if err != nil {
		return fmt.Errorf("sign local address record: %w", err)
	}
	certifiedBook, ok := peerstore.GetCertifiedAddrBook(h.Peerstore())
	if !ok {
		return fmt.Errorf("peerstore does not support certified address records")
	}
	if _, err := certifiedBook.ConsumePeerRecord(signedRecord, peerstore.PermanentAddrTTL); err != nil {
		return fmt.Errorf("store local signed address record: %w", err)
	}

	current := make([]event.UpdatedAddress, 0, len(after))
	for _, addr := range multiaddr.Unique(after) {
		action := event.Maintained
		if containsAddr(added, addr) {
			action = event.Added
		}
		current = append(current, event.UpdatedAddress{Address: addr, Action: action})
	}
	removedUpdates := make([]event.UpdatedAddress, 0, len(removed))
	for _, addr := range removed {
		removedUpdates = append(removedUpdates, event.UpdatedAddress{Address: addr, Action: event.Removed})
	}

	emitter, err := h.EventBus().Emitter(new(event.EvtLocalAddressesUpdated))
	if err != nil {
		return fmt.Errorf("create local address update emitter: %w", err)
	}
	defer emitter.Close()
	return emitter.Emit(event.EvtLocalAddressesUpdated{
		Diffs:            true,
		Current:          current,
		Removed:          removedUpdates,
		SignedPeerRecord: signedRecord,
	})
}

// invalidateInterfaceListenAddressCache makes Swarm resolve wildcard listeners
// against the current Android interfaces on the next Identify observation.
// In go-libp2p v0.48.0, an empty ListenClose invalidates only that cache and
// matches no listener, so active TCP/QUIC listeners remain untouched.
func invalidateInterfaceListenAddressCache(n network.Network) bool {
	sw, ok := n.(*swarm.Swarm)
	if !ok {
		return false
	}
	sw.ListenClose()
	return true
}

func refreshConcreteLANListenersForNetworkChange(h host.Host, tcpPort int, udpPort int, trace string) error {
	if err := refreshConcreteLANListeners(h, tcpPort, udpPort, trace); err != nil {
		return err
	}

	sw, ok := h.Network().(*swarm.Swarm)
	if !ok {
		return fmt.Errorf("TCP listener rebind requires libp2p swarm, got %T", h.Network())
	}
	desiredTCP, _ := splitListenerAddrsByTransport(buildWildcardListenerAddrs(tcpPort, udpPort))
	if len(desiredTCP) == 0 {
		return fmt.Errorf("TCP listener rebind has no wildcard address")
	}

	logConnectTrace(trace, "listener network transition: closing tcp=%s", formatMultiaddrs(desiredTCP))
	sw.ListenClose(desiredTCP...)
	for _, addr := range h.Network().ListenAddresses() {
		for _, closedAddr := range desiredTCP {
			if addr.Equal(closedAddr) {
				return fmt.Errorf("TCP listener remained after close: %s", addr)
			}
		}
	}
	if err := h.Network().Listen(desiredTCP...); err != nil {
		return fmt.Errorf("rebind TCP listener: %w", err)
	}
	logConnectTrace(trace, "listener network transition: rebound tcp=%s", formatMultiaddrs(desiredTCP))
	return nil
}

func refreshConcreteLANListeners(h host.Host, tcpPort int, udpPort int, trace string) error {
	if h == nil || h.Network() == nil {
		return fmt.Errorf("listener baseline unavailable: host network is nil")
	}

	current := h.Network().ListenAddresses()
	currentConcrete := filterConcreteLANListenerAddrs(current, tcpPort, udpPort)
	desiredConcrete := buildWildcardListenerAddrs(tcpPort, udpPort)
	toAdd, toRemove := diffMultiaddrs(desiredConcrete, currentConcrete)
	beforeState := getListenerTransportState(current, h, tcpPort, udpPort)
	desiredTCP, desiredQUIC := splitListenerAddrsByTransport(desiredConcrete)

	logConnectTrace(trace,
		"listener soft reset: current=%s desired=%s add=%s remove=%s beforeState=%s",
		formatMultiaddrs(currentConcrete),
		formatMultiaddrs(desiredConcrete),
		formatMultiaddrs(toAdd),
		formatMultiaddrs(toRemove),
		beforeState.DebugString(),
	)

	if sw, ok := h.Network().(*swarm.Swarm); ok {
		if len(toRemove) > 0 {
			sw.ListenClose(toRemove...)
		}
	}

	afterClose := h.Network().ListenAddresses()
	afterCloseConcrete := filterConcreteLANListenerAddrs(afterClose, tcpPort, udpPort)
	currentTCP, currentQUIC := splitListenerAddrsByTransport(afterCloseConcrete)
	missingTCP, _ := diffMultiaddrs(desiredTCP, currentTCP)
	if len(missingTCP) > 0 {
		listenOnAddrs(h, trace, "listener ensure tcp", missingTCP)
	}

	for attempt := 1; attempt <= quicListenerRestoreAttempts; attempt++ {
		currentState := getListenerTransportState(nil, h, tcpPort, udpPort)
		if currentState.HasQUIC() || len(desiredQUIC) == 0 {
			break
		}
		if attempt > 1 {
			time.Sleep(quicListenerRestoreRetryDelay)
		}
		currentLocal := filterConcreteLANListenerAddrs(h.Network().ListenAddresses(), tcpPort, udpPort)
		_, currentQUIC = splitListenerAddrsByTransport(currentLocal)
		missingQUIC, _ := diffMultiaddrs(desiredQUIC, currentQUIC)
		if len(missingQUIC) == 0 {
			missingQUIC = desiredQUIC
		}
		logConnectTrace(
			trace,
			"listener ensure quic: attempt=%d/%d currentState=%s missing=%s",
			attempt,
			quicListenerRestoreAttempts,
			currentState.DebugString(),
			formatMultiaddrs(missingQUIC),
		)
		listenOnAddrs(h, trace, "listener ensure quic", missingQUIC)
	}

	afterAddrs := h.Network().ListenAddresses()
	afterState := getListenerTransportState(afterAddrs, h, tcpPort, udpPort)
	if !afterState.HasQUIC() && len(desiredQUIC) > 0 {
		logConnectTrace(
			trace,
			"listener soft reset: QUIC 未恢复 desired=%s after=%s afterState=%s",
			formatMultiaddrs(desiredQUIC),
			formatMultiaddrs(afterAddrs),
			afterState.DebugString(),
		)
		repairMissingQUICBaseline(h, tcpPort, udpPort, trace, desiredConcrete)
		afterAddrs = h.Network().ListenAddresses()
		afterState = getListenerTransportState(afterAddrs, h, tcpPort, udpPort)
	}
	logConnectTrace(trace, "listener soft reset: after=%s afterState=%s", formatMultiaddrs(afterAddrs), afterState.DebugString())
	if (len(desiredTCP) > 0 && !afterState.HasTCP()) || (len(desiredQUIC) > 0 && !afterState.HasQUIC()) {
		return fmt.Errorf(
			"listener baseline incomplete: tcp=%t quic=%t desired_tcp=%d desired_quic=%d",
			afterState.HasTCP(),
			afterState.HasQUIC(),
			len(desiredTCP),
			len(desiredQUIC),
		)
	}
	if invalidateInterfaceListenAddressCache(h.Network()) {
		logConnectTrace(trace, "listener soft reset: invalidated interface listen address cache")
	}
	return nil
}
