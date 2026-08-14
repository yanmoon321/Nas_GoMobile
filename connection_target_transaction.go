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

// connectViaPeerConnectionRegistry connects the main NAS target through the
// Host-owned Registry/Resolver with a purpose=nas lease keyed by the v1 attempt
// ID. The lease stays active after this goroutine returns so DisconnectTarget
// can release it; make-before-break replaces a prior main NAS lease only after
// the new lease is held.
func (n *MobileNode) connectViaPeerConnectionRegistry(
	attemptCtx context.Context,
	h host.Host,
	trace string,
	nasPeerID string,
	connectionAttemptID string,
) (bool, error) {
	n.mu.RLock()
	runtime := n.identifyRuntime
	hostInstanceID := n.hostInstanceID
	n.mu.RUnlock()
	if runtime == nil || runtime.hostInstanceID != hostInstanceID {
		return false, fmt.Errorf("主 NAS 连接注册不可用")
	}
	targetPeerID, err := peer.Decode(nasPeerID)
	if err != nil {
		return false, fmt.Errorf("解析NAS节点ID失败: %v", err)
	}
	if err := attemptCtx.Err(); err != nil {
		return false, err
	}
	lease, err := runtime.acquirePeerConnection(attemptCtx, peerConnectionAcquireRequest{
		target:    targetPeerID,
		purpose:   peerConnectionPurposeNAS,
		requestID: connectionAttemptID,
	})
	if err != nil {
		logConnectTrace(trace, "主 NAS Registry acquire 失败: %v", err)
		return false, fmt.Errorf("主 NAS 连接注册失败: %w", err)
	}
	if err := attemptCtx.Err(); err != nil {
		_ = runtime.releasePeerConnection(lease.leaseID)
		return false, err
	}

	// Re-check the transaction identity after the acquire side effect: a newer
	// attempt or host lifecycle change during the dial must not commit this lease.
	n.mu.Lock()
	current := n.hostInstanceID == hostInstanceID &&
		n.identifyRuntime == runtime &&
		!n.hostStopping &&
		n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID)
	previousLeaseID := n.mainNASLeaseID
	previousLeaseRuntime := n.mainNASLeaseRuntime
	n.mu.Unlock()
	if !current {
		_ = runtime.releasePeerConnection(lease.leaseID)
		return false, context.Canceled
	}

	// Make-before-break: release the previous main NAS lease before committing
	// the new one, but only when it belongs to this same runtime. A lease owned
	// by an older (closed) runtime was already torn down with its registry.
	if previousLeaseID != "" && previousLeaseID != lease.leaseID && previousLeaseRuntime == runtime {
		if relErr := runtime.releasePeerConnection(previousLeaseID); relErr != nil {
			logConnectTrace(trace, "主 NAS 旧 lease 释放失败: %v（保留旧 lease）", relErr)
			_ = runtime.releasePeerConnection(lease.leaseID)
			return false, fmt.Errorf("主 NAS 旧 lease 释放失败: %w", relErr)
		}
	}

	// Commit the new lease under the lock. If the old binding was released above,
	// first verify it still matches what we released, then clear it so a failed
	// final validation never leaves fields pointing at a released lease.
	n.mu.Lock()
	if previousLeaseID != "" && previousLeaseID != lease.leaseID {
		if n.mainNASLeaseID != previousLeaseID || n.mainNASLeaseRuntime != previousLeaseRuntime {
			n.mu.Unlock()
			_ = runtime.releasePeerConnection(lease.leaseID)
			return false, context.Canceled
		}
		n.mainNASLeaseID = ""
		n.mainNASLeaseTarget = peer.ID("")
		n.mainNASLeaseRuntime = nil
	}
	if attemptCtx.Err() != nil ||
		n.hostInstanceID != hostInstanceID ||
		n.identifyRuntime != runtime ||
		n.hostStopping ||
		!n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID) {
		n.mu.Unlock()
		_ = runtime.releasePeerConnection(lease.leaseID)
		return false, context.Canceled
	}
	n.mainNASLeaseID = lease.leaseID
	n.mainNASLeaseTarget = targetPeerID
	n.mainNASLeaseRuntime = runtime
	n.targetPeer = peer.AddrInfo{ID: targetPeerID}
	n.mu.Unlock()

	logConnectTrace(trace, "主 NAS 经 PeerConnectionRegistry 连接 target=%s", targetPeerID)
	return true, nil
}
