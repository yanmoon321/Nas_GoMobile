package nasapp

import (
	"fmt"
	"strings"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

func (n *MobileNode) captureDisconnectAttemptLocked(targetPeerID string) string {
	if strings.TrimSpace(targetPeerID) == "" ||
		n.activeTargetAttemptPeerID != strings.TrimSpace(targetPeerID) {
		return ""
	}
	return n.activeTargetAttemptID
}

func (n *MobileNode) emitCapturedDisconnectState(targetPeerID string, connectionAttemptID string, trigger string) {
	if strings.TrimSpace(connectionAttemptID) == "" {
		directPathLogf("diagnostic-only unowned disconnect target=%s trigger=%s", targetPeerID, trigger)
		return
	}
	n.emitTransportStateAsyncForAttempt(
		targetPeerID,
		"disconnected",
		"none",
		"",
		trigger,
		connectionAttemptID,
	)
}

// DisconnectRelay clears the app session's relay binding. AutoRelay owns relay
// reservations for the whole host lifecycle and is stopped only by Stop.
func (n *MobileNode) DisconnectRelay() {
	n.connectMu.Lock()
	defer n.connectMu.Unlock()

	n.mu.Lock()
	trace := n.nextConnectTraceLocked()
	logConnectTrace(trace, "清理会话 relay 绑定，保留 host-owned AutoRelay reservation...")
	targetPeerID := ""
	if n.targetPeer.ID != "" {
		targetPeerID = n.targetPeer.ID.String()
	}
	connectionAttemptID := n.captureDisconnectAttemptLocked(targetPeerID)
	n.relayPeer = peer.AddrInfo{}
	n.clearDirectPathTraceLocked()
	n.mu.Unlock()

	// AutoRelay may still own this peer connection and reservation. Closing it
	// here only creates reconnect churn and cannot stop its renewal loop.
	logConnectTrace(trace, "会话 relay 绑定已清理；AutoRelay 继续归 host 生命周期所有")
	n.emitCapturedDisconnectState(targetPeerID, connectionAttemptID, "disconnect_relay")
}

// DisconnectTarget disconnects the current target while preserving host and relay state.
func (n *MobileNode) DisconnectTarget() (err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("DisconnectTarget", r)
			err = fmt.Errorf("DisconnectTarget panic: %v", r)
		}
	}()

	n.connectMu.Lock()
	defer n.connectMu.Unlock()

	n.mu.Lock()
	if n.h == nil {
		n.mu.Unlock()
		return nil
	}
	if n.targetPeer.ID == "" {
		n.mu.Unlock()
		return nil
	}

	trace := n.nextConnectTraceLocked()
	h := n.h
	targetPeerID := n.targetPeer.ID
	targetPeerIDStr := targetPeerID.String()
	connectionAttemptID := n.captureDisconnectAttemptLocked(targetPeerIDStr)
	n.mu.Unlock()
	logConnectTrace(trace, "DisconnectTarget: 断开 target=%s", targetPeerID)

	forceDisconnectPeerOnHost(h, targetPeerID, trace)
	waitForPeerDisconnectedOnHost(h, targetPeerID, trace, peerDisconnectTimeout)
	clearPeerBackoffForHost(h, targetPeerID)

	n.mu.Lock()
	if n.h == h && n.targetPeer.ID == targetPeerID {
		n.clearDirectPathTraceForPeerLocked(targetPeerID)
		n.targetPeer = peer.AddrInfo{}
	}
	n.mu.Unlock()

	logConnectTrace(trace, "DisconnectTarget: 完成 target=%s", targetPeerID)
	n.emitCapturedDisconnectState(targetPeerIDStr, connectionAttemptID, "disconnect_target")
	return nil
}

func (n *MobileNode) forceDisconnectPeer(peerID peer.ID, trace string) {
	if n == nil {
		return
	}
	n.mu.RLock()
	h := n.h
	n.mu.RUnlock()
	forceDisconnectPeerOnHost(h, peerID, trace)
}

func forceDisconnectPeerOnHost(h host.Host, peerID peer.ID, trace string) {
	if h == nil {
		logConnectTrace(trace, "forceDisconnectPeer: host unavailable, skip peer=%s", peerID)
		return
	}
	netw := h.Network()
	if netw == nil {
		logConnectTrace(trace, "forceDisconnectPeer: network unavailable, skip peer=%s", peerID)
		return
	}

	conns := netw.ConnsToPeer(peerID)
	logConnectTrace(trace, "forceDisconnectPeer: start peer=%s connectedness=%s conns=%d", peerID, connectednessToString(netw.Connectedness(peerID)), len(conns))
	for _, conn := range conns {
		_ = conn.Close()
	}

	remaining := netw.ConnsToPeer(peerID)
	if len(remaining) > 0 {
		logConnectTrace(trace, "forceDisconnectPeer: %s 残留连接 %d 条，二次清理", peerID, len(remaining))
		for _, conn := range remaining {
			_ = conn.Close()
		}
	}

	logConnectTrace(trace, "forceDisconnectPeer: %s 清理完成 connectedness=%s conns=%d",
		peerID,
		connectednessToString(netw.Connectedness(peerID)),
		len(netw.ConnsToPeer(peerID)),
	)
}

func shouldCloseTargetConnForNetworkTransition(remoteAddr multiaddr.Multiaddr) bool {
	return classifyConnRemote(remoteAddr) != "relay"
}

// closeStaleDirectTargetConnsOnHost invalidates connections bound to the old
// radio while preserving an already usable circuit path to the same target.
func closeStaleDirectTargetConnsOnHost(h host.Host, targetPeerID peer.ID, trace string) (closedDirect int, preservedRelay int) {
	if h == nil || h.Network() == nil || targetPeerID == "" {
		return 0, 0
	}

	conns := h.Network().ConnsToPeer(targetPeerID)
	for _, conn := range conns {
		if conn == nil {
			continue
		}
		if !shouldCloseTargetConnForNetworkTransition(conn.RemoteMultiaddr()) {
			preservedRelay++
			continue
		}
		_ = conn.Close()
		closedDirect++
	}
	logConnectTrace(
		trace,
		"网络代际切换：target connection 选择性清理 target=%s closedDirect=%d preservedRelay=%d before=%s after=%s",
		targetPeerID,
		closedDirect,
		preservedRelay,
		formatConnRemotes(conns),
		formatConnRemotes(h.Network().ConnsToPeer(targetPeerID)),
	)
	return closedDirect, preservedRelay
}
