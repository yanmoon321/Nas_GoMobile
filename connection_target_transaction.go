package nasapp

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/multiformats/go-multiaddr"
)

func connectTargetWithAddrs(attemptCtx context.Context, h host.Host, trace string, stage string, targetPeerID peer.ID, addrs []multiaddr.Multiaddr, timeout time.Duration) error {
	if h == nil {
		return fmt.Errorf("节点未启动")
	}
	if targetPeerID == "" {
		return fmt.Errorf("目标节点为空")
	}
	if len(addrs) == 0 {
		return fmt.Errorf("无可用地址")
	}

	// Address ownership was committed by the attempt-linearized caller. Passing
	// them again would let BasicHost.Connect reinsert stale candidates before it
	// observes a cancelled context.
	targetPeerAddrInfo := peer.AddrInfo{ID: targetPeerID}
	logConnectTrace(trace, "%s peerstore 地址: %s", stage, formatMultiaddrs(h.Peerstore().Addrs(targetPeerID)))

	connectCtx, connectCancel := context.WithTimeout(attemptCtx, timeout)
	defer connectCancel()
	return h.Connect(connectCtx, targetPeerAddrInfo)
}

// resetTargetPeerstoreToRelayRoute starts a new network generation with only
// the currently configured circuit route. Direct addresses are learned again
// by Identify/DCUtR; carrying them across a radio switch revives stale NAT and
// LAN endpoints.
func resetTargetPeerstoreToRelayRoute(store peerstore.Peerstore, targetPeerID peer.ID, relayAddrs []multiaddr.Multiaddr) {
	if store == nil || targetPeerID == "" {
		return
	}
	store.ClearAddrs(targetPeerID)
	store.AddAddrs(targetPeerID, multiaddr.Unique(relayAddrs), peerstore.TempAddrTTL)
}

func (n *MobileNode) isTargetAttemptCurrentLocked(h host.Host, targetPeerID peer.ID, connectionAttemptID string) bool {
	if n.h != h {
		return false
	}
	if strings.TrimSpace(connectionAttemptID) == "" {
		return true
	}
	return n.activeTargetAttemptID == connectionAttemptID &&
		n.activeTargetAttemptPeerID == targetPeerID.String()
}

func (n *MobileNode) ensureTargetAttemptCurrent(h host.Host, targetPeerID peer.ID, connectionAttemptID string) error {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if !n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID) {
		return context.Canceled
	}
	return nil
}

func (n *MobileNode) ensureTargetDialAttemptCurrent(
	attemptCtx context.Context,
	internalAttemptID uint64,
	h host.Host,
	targetPeerID peer.ID,
	connectionAttemptID string,
) error {
	if err := attemptCtx.Err(); err != nil {
		return err
	}
	if err := n.runRelaySideEffectForAttempt(attemptCtx, internalAttemptID, func() {}); err != nil {
		return err
	}
	return n.ensureTargetAttemptCurrent(h, targetPeerID, connectionAttemptID)
}

func (n *MobileNode) commitTargetPeerForAttempt(h host.Host, targetPeerID peer.ID, relayAddrs []multiaddr.Multiaddr, connectionAttemptID string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID) {
		return context.Canceled
	}
	n.targetPeer = peer.AddrInfo{ID: targetPeerID, Addrs: relayAddrs}
	return nil
}

func (n *MobileNode) commitRelayPeerForAttempt(h host.Host, targetPeerID peer.ID, relayInfo peer.AddrInfo, connectionAttemptID string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID) {
		return context.Canceled
	}
	n.relayPeer = relayInfo
	return nil
}
