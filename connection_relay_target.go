package nasapp

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

func (n *MobileNode) connectTargetViaRelay(attemptCtx context.Context, h host.Host, trace string, relayInfo peer.AddrInfo, targetPeerID peer.ID, force bool, connectionAttemptID string, internalAttemptID uint64) error {
	if n == nil || h == nil {
		return fmt.Errorf("节点未启动")
	}
	if targetPeerID == "" {
		return fmt.Errorf("目标节点为空")
	}
	if err := attemptCtx.Err(); err != nil {
		return err
	}
	if err := n.ensureTargetAttemptCurrent(h, targetPeerID, connectionAttemptID); err != nil {
		return err
	}
	if err := n.runRelaySideEffectForAttempt(attemptCtx, internalAttemptID, func() {}); err != nil {
		return err
	}

	relayAddrs, err := buildTargetRelayAddrs(relayInfo, targetPeerID)
	if err != nil {
		logConnectTrace(trace, "构造目标中继地址失败: %v", err)
		return err
	}

	logConnectTrace(trace, "目标: %s, source=relay 候选地址: %d", targetPeerID, len(relayAddrs))
	logConnectTrace(trace, "目标当前 peerstore 地址: %s", formatMultiaddrs(h.Peerstore().Addrs(targetPeerID)))

	n.mu.RLock()
	existingTarget := n.targetPeer.ID
	currentHost := n.h
	n.mu.RUnlock()
	if currentHost != h {
		return fmt.Errorf("host lifecycle changed before target connection")
	}

	// A non-forced reconnect to the same NAS must be make-before-break. A real
	// target change is the only non-forced replacement case.
	if shouldReplaceTargetForRelay(existingTarget, targetPeerID) {
		if err := n.runRelaySideEffectForAttempt(attemptCtx, internalAttemptID, func() {
			forceDisconnectPeerOnHost(h, existingTarget, trace)
		}); err != nil {
			return err
		}
		if err := n.waitForPeerDisconnectedForAttempt(attemptCtx, internalAttemptID, h, existingTarget, trace, peerDisconnectTimeout); err != nil {
			return err
		}
		n.mu.Lock()
		if n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID) && n.targetPeer.ID == existingTarget {
			n.clearDirectPathTraceForPeerLocked(existingTarget)
		}
		n.mu.Unlock()
	}
	if err := n.runRelaySideEffectForAttempt(attemptCtx, internalAttemptID, func() {
		clearPeerBackoffForHost(h, targetPeerID)
		if force {
			resetTargetPeerstoreToRelayRoute(h.Peerstore(), targetPeerID, relayAddrs)
		} else {
			h.Peerstore().AddAddrs(targetPeerID, multiaddr.Unique(relayAddrs), peerstore.TempAddrTTL)
		}
	}); err != nil {
		return err
	}
	if force {
		logConnectTrace(trace, "网络代际切换：已清理 target 旧地址，仅保留当前 relay route=%s", formatMultiaddrs(relayAddrs))
	}

	if err := n.commitTargetPeerForAttempt(h, targetPeerID, relayAddrs, connectionAttemptID); err != nil {
		return err
	}
	// Direct-upgrade attribution belongs to the v1 transaction contract. The
	// retained legacy ABI has no transaction ID and must not be rejected merely
	// because it cannot create a v1 attribution record.
	if strings.TrimSpace(connectionAttemptID) != "" {
		n.mu.Lock()
		armed := n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID) &&
			n.armDirectUpgradeAttributionLocked(targetPeerID, connectionAttemptID)
		n.mu.Unlock()
		if !armed {
			return context.Canceled
		}
	}

	targetDialErr := connectTargetWithAddrs(attemptCtx, h, trace, "目标写入后", targetPeerID, relayAddrs, 10*time.Second)
	if err := n.ensureTargetDialAttemptCurrent(attemptCtx, internalAttemptID, h, targetPeerID, connectionAttemptID); err != nil {
		return err
	}
	if targetDialErr != nil {
		errStr := targetDialErr.Error()
		logConnectTrace(trace, "目标预热失败后的 peerstore 地址: %s", formatMultiaddrs(h.Peerstore().Addrs(targetPeerID)))
		n.mu.RLock()
		summary := n.connectionDebugSummaryLocked()
		n.mu.RUnlock()
		logConnectTrace(trace, "目标预热失败 class=%s err=%v snapshot=%s", classifyStreamError(targetDialErr), targetDialErr, summary)

		if strings.Contains(errStr, "NO_RESERVATION") {
			logConnectTrace(trace, "NAS 端无预留 (NO_RESERVATION)，不启动后台重获")
			return fmt.Errorf("NAS 节点未在中继注册 (NO_RESERVATION): %v", targetDialErr)
		}
		if strings.Contains(errStr, "rate limit") {
			logConnectTrace(trace, "中继限流 (rate limit)，不启动后台重获")
			return fmt.Errorf("中继服务器限流 (rate limit): %v", targetDialErr)
		}
		return fmt.Errorf("目标节点不可达: %v", targetDialErr)
	}

	logConnectTrace(trace, "目标预热成功后的 peerstore 地址: %s", formatMultiaddrs(h.Peerstore().Addrs(targetPeerID)))
	logConnectTrace(trace, "目标预热成功；直连升级交由 libp2p Identify/DCUtR，不回灌旧 peerstore 候选")
	n.mu.RLock()
	if n.h == h {
		n.logLocalAddrDiagnosticsLocked(trace, "target_prewarm_success")
	}
	n.mu.RUnlock()
	return nil
}

func shouldReplaceTargetForRelay(existingTarget peer.ID, requestedTarget peer.ID) bool {
	return existingTarget != "" && existingTarget != requestedTarget
}

func shouldReconnectRelayForForcedTransaction(connectedness network.Connectedness) bool {
	return connectedness != network.Connected && connectedness != network.Limited
}

func shouldReconnectRelayForForcedTransactionOnNetwork(
	connectedness network.Connectedness,
	currentLocalIP string,
	relayConnLocalAddrs []multiaddr.Multiaddr,
) bool {
	if shouldReconnectRelayForForcedTransaction(connectedness) {
		return true
	}
	currentLocalIP = parseIPv4String(currentLocalIP)
	if currentLocalIP == "" {
		return true
	}
	for _, addr := range relayConnLocalAddrs {
		ip, err := manet.ToIP(addr)
		if err == nil && ip != nil && ip.String() == currentLocalIP {
			return false
		}
	}
	return true
}

func connLocalMultiaddrs(conns []network.Conn) []multiaddr.Multiaddr {
	result := make([]multiaddr.Multiaddr, 0, len(conns))
	for _, conn := range conns {
		if conn != nil && conn.LocalMultiaddr() != nil {
			result = append(result, conn.LocalMultiaddr())
		}
	}
	return multiaddr.Unique(result)
}

func parseRelayAddrInfo(relayAddr string) (peer.AddrInfo, error) {
	if strings.TrimSpace(relayAddr) == "" {
		return getDefaultRelayAddrInfo(), nil
	}
	maddr := multiaddr.StringCast(relayAddr)
	pinfo, err := peer.AddrInfoFromP2pAddr(maddr)
	if err != nil {
		return peer.AddrInfo{}, fmt.Errorf("解析中继地址失败: %w", err)
	}
	return *pinfo, nil
}
