package nasapp

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// retireFailedDirectConnForProxyFallback removes only the direct connection
// that just failed a safely replayable request. Swarm.NewStream otherwise keeps
// selecting the same half-open direct connection even while a healthy circuit
// is available. Never retire the circuit itself or a connection for another
// peer.
func retireFailedDirectConnForProxyFallback(
	h host.Host,
	targetPeerID peer.ID,
	failedConn network.Conn,
) bool {
	if h == nil || h.Network() == nil || targetPeerID == "" || failedConn == nil ||
		failedConn.RemotePeer() != targetPeerID || failedConn.RemoteMultiaddr() == nil ||
		strings.Contains(failedConn.RemoteMultiaddr().String(), "p2p-circuit") {
		return false
	}

	foundFailedConn := false
	hasRelayFallback := false
	for _, conn := range h.Network().ConnsToPeer(targetPeerID) {
		if conn == nil || conn.RemoteMultiaddr() == nil {
			continue
		}
		if conn == failedConn {
			foundFailedConn = true
		}
		if strings.Contains(conn.RemoteMultiaddr().String(), "p2p-circuit") {
			hasRelayFallback = true
		}
	}
	if !foundFailedConn || !hasRelayFallback {
		return false
	}

	if err := failedConn.Close(); err != nil {
		fmt.Printf("[Proxy] 淘汰失败 direct connection 失败 target=%s err=%v\n", targetPeerID, err)
		return false
	}
	fmt.Printf("[Proxy] 已淘汰失败 direct connection，保留 relay fallback target=%s\n", targetPeerID)
	return true
}

func (n *MobileNode) emitProxyRelayFallbackObservation(
	expectedHost host.Host,
	targetPeerID peer.ID,
) {
	if n == nil || expectedHost == nil || targetPeerID == "" {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.h != expectedHost ||
		n.targetPeer.ID != targetPeerID ||
		n.activeTargetAttemptID == "" ||
		n.activeTargetAttemptPeerID != targetPeerID.String() {
		directPathLogf("proxy relay fallback remains diagnostic because no current target attempt owns it")
		return
	}
	n.emitTransportStateForAttemptLocked(
		targetPeerID.String(),
		"connected",
		"none",
		"",
		"proxy_direct_failed_relay_fallback",
		n.activeTargetAttemptID,
	)
}

func (n *MobileNode) proxyRetryTargetSnapshot(expectedHost host.Host, expectedTarget peer.ID) (host.Host, peer.AddrInfo, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if expectedHost == nil || expectedTarget == "" || n.h != expectedHost || n.targetPeer.ID != expectedTarget {
		return nil, peer.AddrInfo{}, fmt.Errorf("proxy target lifecycle changed")
	}
	return n.h, n.targetPeer, nil
}

func (n *MobileNode) retryProxyResponseHeader(
	expectedHost host.Host,
	expectedTarget peer.AddrInfo,
	proto string,
	request *http.Request,
	rid int64,
	responseHeaderTimeout time.Duration,
) (network.Stream, *http.Response, error) {
	if reconnectErr := n.reconnectTargetForProxy(expectedTarget.ID.String()); reconnectErr != nil {
		return nil, nil, fmt.Errorf("reconnect target: %w", reconnectErr)
	}

	retryHost, retryTarget, snapshotErr := n.proxyRetryTargetSnapshot(expectedHost, expectedTarget.ID)
	if snapshotErr != nil {
		return nil, nil, snapshotErr
	}
	n.mu.RLock()
	nodeCtx := n.ctx
	n.mu.RUnlock()
	if nodeCtx == nil {
		return nil, nil, fmt.Errorf("proxy host lifecycle is unavailable")
	}

	stream, err := openProxyStreamWithContext(nodeCtx, retryHost, retryTarget, proto, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open retry stream: %w", err)
	}
	fail := func(err error) (network.Stream, *http.Response, error) {
		_ = stream.Close()
		return nil, nil, err
	}

	retryRequest := request.Clone(request.Context())
	retryRequest.Body = http.NoBody
	retryRequest.ContentLength = 0
	if err := retryRequest.Write(stream); err != nil {
		return fail(fmt.Errorf("write retry request: %w", err))
	}
	if err := stream.SetReadDeadline(time.Now().Add(responseHeaderTimeout)); err != nil {
		return fail(fmt.Errorf("set retry response deadline: %w", err))
	}
	resp, err := http.ReadResponse(bufio.NewReader(stream), retryRequest)
	if err != nil {
		return fail(fmt.Errorf("read retry response: %w", err))
	}
	return stream, resp, nil
}

func openProxyStreamWithContext(
	nodeCtx context.Context,
	h host.Host,
	targetPeer peer.AddrInfo,
	proto string,
	contentLength int64,
) (network.Stream, error) {
	timeout := 30 * time.Second
	if contentLength > 10*1024*1024 {
		timeout = time.Minute
	}
	streamCtx, streamCancel := context.WithTimeout(nodeCtx, timeout)
	defer streamCancel()
	return h.NewStream(
		network.WithAllowLimitedConn(streamCtx, proto),
		targetPeer.ID,
		protocol.ID(proto),
	)
}

func (n *MobileNode) openStreamWithRecovery(h host.Host, targetPeer peer.AddrInfo, proto string, rid int64, contentLength int64) (network.Stream, error) {
	n.mu.RLock()
	nodeCtx := n.ctx
	currentHost := n.h
	n.mu.RUnlock()
	if nodeCtx == nil || currentHost != h {
		return nil, fmt.Errorf("proxy stream host lifecycle changed")
	}

	openStream := func(currHost host.Host, currTarget peer.AddrInfo) (network.Stream, error) {
		return openProxyStreamWithContext(nodeCtx, currHost, currTarget, proto, contentLength)
	}

	stream, err := openStream(h, targetPeer)
	if err == nil {
		return stream, nil
	}

	cls := classifyStreamError(err)
	fmt.Printf("Failed to open stream rid=%d class=%s err=%v\n", rid, cls, err)
	n.logConnectionSnapshot(fmt.Sprintf("[Proxy] 初次开流失败 rid=%d class=%s", rid, cls))
	if !shouldRetryStreamOpen(cls) {
		return nil, err
	}

	fmt.Printf("[Proxy] rid=%d 命中可恢复 stream 错误，尝试清理 backoff 并强制重连目标\n", rid)
	if reconnectErr := n.reconnectTargetForProxy(targetPeer.ID.String()); reconnectErr != nil {
		fmt.Printf("[Proxy] rid=%d 代理自愈重连失败: %v\n", rid, reconnectErr)
		return nil, err
	}

	newHost, newTarget, snapshotErr := n.proxyRetryTargetSnapshot(h, targetPeer.ID)
	if snapshotErr != nil {
		fmt.Printf("[Proxy] rid=%d 代理自愈后 target 生命周期已变化: %v\n", rid, snapshotErr)
		return nil, snapshotErr
	}

	stream, retryErr := openStream(newHost, newTarget)
	if retryErr != nil {
		retryCls := classifyStreamError(retryErr)
		fmt.Printf("Retry open stream failed rid=%d class=%s err=%v\n", rid, retryCls, retryErr)
		n.logConnectionSnapshot(fmt.Sprintf("[Proxy] 重试开流失败 rid=%d class=%s", rid, retryCls))
		return nil, retryErr
	}

	fmt.Printf("[Proxy] rid=%d 自愈重试开流成功\n", rid)
	return stream, nil
}

func (n *MobileNode) reconnectTargetForProxy(targetPeerID string) error {
	if strings.TrimSpace(targetPeerID) == "" {
		return fmt.Errorf("target peer id is empty")
	}
	n.mu.RLock()
	hostInstanceID := n.hostInstanceID
	n.mu.RUnlock()
	recoveryKey := hostScopedRecoveryKey(hostInstanceID, "proxy", targetPeerID)
	return n.proxyRecovery.run(recoveryKey, func() error {
		n.mu.RLock()
		stillCurrent := hostInstanceID != "" && n.hostInstanceID == hostInstanceID
		n.mu.RUnlock()
		if !stillCurrent {
			return context.Canceled
		}
		return n.reconnectTargetForProxyOnce(targetPeerID)
	})
}

func (n *MobileNode) reconnectTargetForProxyOnce(targetPeerID string) error {
	n.mu.RLock()
	h := n.h
	target := n.targetPeer
	relay := n.relayPeer
	nodeCtx := n.ctx
	n.mu.RUnlock()

	if h == nil {
		return fmt.Errorf("node not started")
	}
	if target.ID == "" || target.ID.String() != targetPeerID {
		return fmt.Errorf("target peer not set")
	}
	if relay.ID == "" || len(relay.Addrs) == 0 {
		return fmt.Errorf("relay peer not set")
	}
	if connectedness := h.Network().Connectedness(relay.ID); connectedness != network.Connected && connectedness != network.Limited {
		return fmt.Errorf("relay is not connected: %s", connectednessToString(connectedness))
	}

	relayAddrs, err := buildTargetRelayAddrs(relay, target.ID)
	if err != nil {
		return fmt.Errorf("build target relay addresses: %w", err)
	}
	clearPeerBackoffForHost(h, target.ID)
	h.Peerstore().AddAddrs(target.ID, relayAddrs, peerstore.TempAddrTTL)
	recoveryCtx, cancel := context.WithTimeout(nodeCtx, 10*time.Second)
	defer cancel()

	n.logConnectionSnapshot("[Proxy] 自愈复用现有 relay 前快照")
	if err := h.Connect(recoveryCtx, peer.AddrInfo{ID: target.ID, Addrs: relayAddrs}); err != nil {
		return fmt.Errorf("reuse relay to reconnect target: %w", err)
	}
	return nil
}
