package nasapp

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mrand "math/rand"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/core/record"

	_ "github.com/libp2p/go-libp2p/p2p/host/autonat/pb"
	basichost "github.com/libp2p/go-libp2p/p2p/host/basic"
	_ "github.com/libp2p/go-libp2p/p2p/host/peerstore/pstoreds/pb"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	autonatv2 "github.com/libp2p/go-libp2p/p2p/protocol/autonatv2"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	_ "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
	_ "github.com/libp2p/go-libp2p/p2p/protocol/holepunch/pb"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	_ "github.com/libp2p/go-libp2p/p2p/protocol/identify/pb"
	_ "github.com/libp2p/go-libp2p/p2p/security/noise/pb"

	// quic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	// "github.com/libp2p/go-libp2p/p2p/transport/tcp"
	_ "github.com/libp2p/go-libp2p/p2p/transport/webrtc/pb"

	"github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"

	log "github.com/ipfs/go-log/v2"

	_ "golang.org/x/mobile/bind"
)

func init() {
	// 初始化随机数种子
	mrand.Seed(time.Now().UnixNano())
}

var logger = log.Logger("nasapp")

const relayReconnectCooldown = 3 * time.Second
const proxyRecoveryFailureCooldown = 3 * time.Second
const proxyControlProbeResponseHeaderTimeout = 4 * time.Second
const proxyDefaultResponseHeaderTimeout = 300 * time.Second
const peerDisconnectTimeout = 5 * time.Second
const peerDisconnectPollInterval = 100 * time.Millisecond
const quicListenerRestoreAttempts = 2
const quicListenerRestoreRetryDelay = 300 * time.Millisecond
const directUpgradeObservationDelay = 1500 * time.Millisecond

// proxyResponseHeaderTimeout limits only the small, idempotent connection
// probe. Business requests retain the existing long response-header budget.
func proxyResponseHeaderTimeout(method, path string) time.Duration {
	if method == http.MethodPost && path == "/login/checkSuper" {
		return proxyControlProbeResponseHeaderTimeout
	}
	return proxyDefaultResponseHeaderTimeout
}

// ============================================================================
// 公网地址探测结果（全局变量）
// ============================================================================

var (
	// 当前网络环境下可广播的单个 LAN IPv4 地址（由 anet 维护）
	currentLANIP string

	// 保护锁
	publicAddrMu sync.RWMutex

	enableAddrsFactoryLog = false

	// A new Go host owns a new path-event epoch. Flutter pairs this with the
	// per-host sequence so a restarted host can safely begin its sequence again.
	pathEventEpochCounter atomic.Uint64
)

func SetAddrsFactoryLogEnabled(enabled bool) {
	publicAddrMu.Lock()
	enableAddrsFactoryLog = enabled
	publicAddrMu.Unlock()
}

func setCurrentLANIP(localIP string) {
	publicAddrMu.Lock()
	defer publicAddrMu.Unlock()
	currentLANIP = parseIPv4String(localIP)
}

func getCurrentLANIP() string {
	publicAddrMu.RLock()
	defer publicAddrMu.RUnlock()
	return currentLANIP
}

func logRecoveredPanic(scope string, recovered any) {
	fmt.Printf("[panic] %s recovered: %v\n%s\n", scope, recovered, debug.Stack())
}

// ============================================================================
// 常量配置
// ============================================================================

const (
	// 默认中继服务器配置
	defaultRelayPeerID      = "QmNzongizPKm6yo1R6riwG4tVEsZmZD6hKriBvAMKHMHcs"
	defaultRelayIP          = "8.138.0.243"
	defaultRelayPort        = 31003
	maxTargetAddrCandidates = 16

	// 协议标识符
	ProtocolNasMsg    = "/wxb_msg"    // 接收 NAS 主动推送的消息（如传输进度）
	ProtocolPathEvent = "/path_event" // 路径事件推送
)

// ============================================================================
// 辅助函数
// ============================================================================

// getDefaultRelayAddrInfo 获取默认中继服务器的地址信息
func getDefaultRelayAddrInfo() peer.AddrInfo {
	pid, err := peer.Decode(defaultRelayPeerID)
	if err != nil {
		logger.Fatal("Failed to decode relay PID:", err)
	}

	tcpAddr, _ := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/tcp/%d", defaultRelayIP, defaultRelayPort))
	quicAddr, _ := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", defaultRelayIP, defaultRelayPort))

	return peer.AddrInfo{
		ID:    pid,
		Addrs: []multiaddr.Multiaddr{tcpAddr, quicAddr},
	}
}

// clearPeerBackoff 清除指定节点的 backoff 记录
// 用于避免 "dial backoff" 错误，允许立即重新连接
func (n *MobileNode) clearPeerBackoff(peerID peer.ID) {
	if n == nil {
		return
	}
	n.mu.RLock()
	h := n.h
	n.mu.RUnlock()
	clearPeerBackoffForHost(h, peerID)
}

func clearPeerBackoffForHost(h host.Host, peerID peer.ID) {
	if peerID == "" {
		return
	}
	if h == nil {
		fmt.Printf("[clearPeerBackoff] host unavailable, skip peer=%s\n", peerID)
		return
	}
	netw := h.Network()
	if netw == nil {
		fmt.Printf("[clearPeerBackoff] network unavailable, skip peer=%s\n", peerID)
		return
	}
	if sw, ok := netw.(*swarm.Swarm); ok {
		sw.Backoff().Clear(peerID)
		fmt.Printf("已清除 %s 的 backoff 记录\n", peerID)
	}
}

func (n *MobileNode) waitForPeerDisconnected(peerID peer.ID, trace string, timeout time.Duration) bool {
	if n == nil {
		return true
	}
	n.mu.RLock()
	h := n.h
	n.mu.RUnlock()
	return waitForPeerDisconnectedOnHost(h, peerID, trace, timeout)
}

func waitForPeerDisconnectedOnHost(h host.Host, peerID peer.ID, trace string, timeout time.Duration) bool {
	if peerID == "" || h == nil {
		return true
	}
	netw := h.Network()
	if netw == nil {
		return true
	}

	deadline := time.Now().Add(timeout)
	for {
		conns := netw.ConnsToPeer(peerID)
		connectedness := netw.Connectedness(peerID)
		if connectedness == network.NotConnected && len(conns) == 0 {
			logConnectTrace(trace, "waitForPeerDisconnected: peer=%s 已断开", peerID)
			return true
		}

		for _, conn := range conns {
			_ = conn.Close()
		}

		if time.Now().After(deadline) {
			logConnectTrace(trace, "waitForPeerDisconnected: timeout peer=%s connectedness=%s conns=%d",
				peerID,
				connectednessToString(connectedness),
				len(conns),
			)
			return false
		}
		time.Sleep(peerDisconnectPollInterval)
	}
}

func (n *MobileNode) waitForPeerDisconnectedForAttempt(attemptCtx context.Context, attemptID uint64, h host.Host, peerID peer.ID, trace string, timeout time.Duration) error {
	if peerID == "" || h == nil || h.Network() == nil {
		return nil
	}
	netw := h.Network()
	deadline := time.Now().Add(timeout)
	for {
		conns := netw.ConnsToPeer(peerID)
		connectedness := netw.Connectedness(peerID)
		if connectedness == network.NotConnected && len(conns) == 0 {
			logConnectTrace(trace, "waitForPeerDisconnected: peer=%s 已断开", peerID)
			return nil
		}
		if err := n.runRelaySideEffectForAttempt(attemptCtx, attemptID, func() {
			for _, conn := range conns {
				_ = conn.Close()
			}
		}); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			logConnectTrace(trace, "waitForPeerDisconnected: timeout peer=%s connectedness=%s conns=%d",
				peerID,
				connectednessToString(connectedness),
				len(conns),
			)
			return nil
		}
		timer := time.NewTimer(peerDisconnectPollInterval)
		select {
		case <-timer.C:
		case <-attemptCtx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return attemptCtx.Err()
		}
	}
}

// classifyStreamError 对 stream 错误进行分类，便于诊断
func classifyStreamError(err error) string {
	if err == nil {
		return ""
	}
	es := err.Error()
	switch {
	case strings.Contains(es, "dial backoff"):
		return "dial_backoff"
	case strings.Contains(es, "no active dial"):
		return "no_active_dial"
	case strings.Contains(es, "no good addresses"):
		return "no_good_addresses"
	case strings.Contains(es, "protocol") && strings.Contains(es, "not supported"):
		return "protocol_not_supported"
	default:
		return "unknown"
	}
}

func shouldRetryStreamOpen(class string) bool {
	switch class {
	case "dial_backoff", "no_active_dial", "no_good_addresses":
		return true
	default:
		return false
	}
}

func shouldRecoverProxyResponseHeader(method, path string, contentLength int64, err error) bool {
	isReplayableProbe := method == http.MethodPost && path == "/login/checkSuper"
	isReplayableRead := method == http.MethodGet || method == http.MethodHead
	if err == nil || contentLength != 0 || (!isReplayableRead && !isReplayableProbe) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "stream reset") ||
		strings.Contains(lower, "connection reset") ||
		strings.Contains(lower, "use of closed network connection")
}

var errProxyRecoveryCoolingDown = errors.New("proxy recovery is cooling down")

// proxyRecoveryCoordinator makes concurrent proxy failures share one
// destructive recovery attempt. A failed attempt is cooled down so request
// fan-out cannot repeatedly clear libp2p's dial backoff.
type proxyRecoveryCoordinator struct {
	mu          sync.Mutex
	inFlight    map[string]*proxyRecoveryAttempt
	retryAfter  map[string]time.Time
	cooldownFor time.Duration
}

type proxyRecoveryAttempt struct {
	done chan struct{}
	err  error
}

func newProxyRecoveryCoordinator(cooldown time.Duration) *proxyRecoveryCoordinator {
	return &proxyRecoveryCoordinator{cooldownFor: cooldown}
}

func (c *proxyRecoveryCoordinator) run(targetPeerID string, recoverOnce func() error) error {
	c.mu.Lock()
	if c.cooldownFor <= 0 {
		c.cooldownFor = proxyRecoveryFailureCooldown
	}
	if c.inFlight == nil {
		c.inFlight = make(map[string]*proxyRecoveryAttempt)
		c.retryAfter = make(map[string]time.Time)
	}
	if active := c.inFlight[targetPeerID]; active != nil {
		c.mu.Unlock()
		<-active.done
		return active.err
	}
	if retryAfter := c.retryAfter[targetPeerID]; time.Now().Before(retryAfter) {
		c.mu.Unlock()
		return fmt.Errorf("%w: target=%s retry_after=%s", errProxyRecoveryCoolingDown, targetPeerID, retryAfter.Format(time.RFC3339))
	}

	attempt := &proxyRecoveryAttempt{done: make(chan struct{})}
	c.inFlight[targetPeerID] = attempt
	c.mu.Unlock()

	err := recoverOnce()

	c.mu.Lock()
	attempt.err = err
	delete(c.inFlight, targetPeerID)
	if err != nil {
		c.retryAfter[targetPeerID] = time.Now().Add(c.cooldownFor)
	} else {
		delete(c.retryAfter, targetPeerID)
	}
	close(attempt.done)
	c.mu.Unlock()
	return err
}

func buildTargetRelayAddrs(relayInfo peer.AddrInfo, targetPeerID peer.ID) ([]multiaddr.Multiaddr, error) {
	candidateMap := make(map[string]multiaddr.Multiaddr)

	addCandidate := func(addr multiaddr.Multiaddr) {
		if addr == nil {
			return
		}
		key := addr.String()
		if key == "" {
			return
		}
		if _, exists := candidateMap[key]; exists {
			return
		}
		if len(candidateMap) >= maxTargetAddrCandidates {
			return
		}
		candidateMap[key] = addr
	}

	bareRelayCircuitAddr, err := multiaddr.NewMultiaddr(
		"/p2p/" + relayInfo.ID.String() + "/p2p-circuit/p2p/" + targetPeerID.String(),
	)
	if err != nil {
		return nil, fmt.Errorf("构造目标中继地址失败: %w", err)
	}
	addCandidate(bareRelayCircuitAddr)

	relayPeerComponent, err := multiaddr.NewMultiaddr("/p2p/" + relayInfo.ID.String())
	if err != nil {
		return nil, fmt.Errorf("构造中继 peer 组件失败: %w", err)
	}
	circuitTargetComponent, err := multiaddr.NewMultiaddr("/p2p-circuit/p2p/" + targetPeerID.String())
	if err != nil {
		return nil, fmt.Errorf("构造中继 target 组件失败: %w", err)
	}

	for _, relayAddr := range relayInfo.Addrs {
		relayUnderlay := relayAddr.Encapsulate(relayPeerComponent)
		addCandidate(relayUnderlay.Encapsulate(circuitTargetComponent))
	}

	result := make([]multiaddr.Multiaddr, 0, len(candidateMap))
	for _, addr := range candidateMap {
		result = append(result, addr)
	}
	return result, nil
}

func multiaddrsToStrings(addrs []multiaddr.Multiaddr) []string {
	if len(addrs) == 0 {
		return nil
	}
	out := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		out = append(out, addr.String())
	}
	return out
}

// ============================================================================
// 核心结构体
// ============================================================================

// directUpgradeAttemptBinding ties asynchronous DCUtR observations to the
// relay transaction that was active when the hole punch actually started.
type directUpgradeAttemptBinding struct {
	hostInstanceID      string
	connectionAttemptID string
	targetPeerID        string
}

// MobileNode manages the libp2p host and proxy server.
type MobileNode struct {
	h          host.Host //主机实例
	ctx        context.Context
	cancel     context.CancelFunc
	proxySrv   *http.Server  //代理服务器实例
	targetPeer peer.AddrInfo //目标节点信息
	relayPeer  peer.AddrInfo // 当前连接的中继节点信息
	mu         sync.RWMutex  // 读写锁提升并发性能
	// connectMu serializes destructive connection side effects. It is separate
	// from mu so libp2p dials never block state snapshots, path events, or
	// cancellation.
	connectMu sync.Mutex
	// relayReconnectGate coalesces and cools down destructive relay redials.
	// It does not own path state; doConnect remains the only producer here.
	relayReconnectGate *relayReconnectGate
	// proxyMu serializes proxy start/stop ownership. It may cover HTTP server
	// I/O, while mu is limited to publishing the proxy snapshot.
	proxyMu sync.Mutex
	// lifecycleMu serializes real host creation and destruction. It keeps a
	// replacement host from overlapping an old host that is still closing.
	lifecycleMu sync.Mutex

	// relayAttemptMu owns cancellation metadata independently from the state lock.
	// Connection I/O runs under connectMu, so cancellation never waits for n.mu.
	relayAttemptMu             sync.Mutex
	relayAttemptID             uint64
	relayAttemptCancel         context.CancelFunc
	relayAttemptTransactionID  string
	relayAttemptTargetPeerID   string
	relayAttemptHostInstanceID string
	// relayAttemptCancellationTerminals prevents a cancel command and the
	// cancelled dial goroutine from publishing the same v1 terminal twice.
	relayAttemptCancellationTerminals map[uint64]struct{}

	// 消息回调处理器
	msgHandler MessageHandler
	// pathEventQueue is the existing /path_event bridge's internal dispatcher,
	// not a second bridge or state store. One worker preserves delivery order.
	pathEventQueue chan queuedPathEvent

	// 代理实际绑定的端口（可能与请求端口不同，当首选端口被占用时）
	proxyActualPort int

	// 当前监听的端口（用于动态添加监听地址）
	tcpPort int
	udpPort int

	// Go 侧连接事务流水号，用于串联一次 doConnect 的底层日志
	connectSequence uint64

	// Proxy stream recovery is independent from the connection lock. It keeps a
	// burst of HTTP proxy requests from serially issuing destructive reconnects.
	proxyRecovery proxyRecoveryCoordinator

	// 直连路径诊断状态。
	// 用于区分当前公网直连是由 DCUtR 打洞建立，还是直接公网拨号建立。
	lastHolePunchPeerID       string
	lastHolePunchSuccess      bool
	lastHolePunchAtUnix       int64
	lastDirectDialPeerID      string
	lastDirectDialSuccess     bool
	lastDirectDialAtUnix      int64
	activeDirectPathPeerID    string
	activeDirectPathSource    string
	activeDirectPathRemote    string
	lastPathEventTargetID     string
	lastPathEventPrimary      string
	lastPathEventRemote       string
	lastPathEventStatus       string
	lastPathEventIssue        string
	lastPathEventDetail       string
	lastPathEventTrigger      string
	lastPathEventAtUnix       int64
	pathEventEpoch            uint64
	pathEventSequence         atomic.Uint64
	hostInstanceID            string
	hostLifecycleToken        *hostLifecycleToken
	activeTargetAttemptID     string
	activeTargetAttemptPeerID string
	directUpgradeBindings     map[peer.ID]directUpgradeAttemptBinding
}

func (n *MobileNode) bindDirectUpgradeLocked(
	target peer.ID,
) (directUpgradeAttemptBinding, bool) {
	if target == "" || n.hostInstanceID == "" ||
		n.activeTargetAttemptID == "" ||
		n.activeTargetAttemptPeerID != target.String() {
		return directUpgradeAttemptBinding{}, false
	}
	binding := directUpgradeAttemptBinding{
		hostInstanceID:      n.hostInstanceID,
		connectionAttemptID: n.activeTargetAttemptID,
		targetPeerID:        n.activeTargetAttemptPeerID,
	}
	if n.directUpgradeBindings == nil {
		n.directUpgradeBindings = make(map[peer.ID]directUpgradeAttemptBinding)
	}
	n.directUpgradeBindings[target] = binding
	return binding, true
}

func (n *MobileNode) takeDirectUpgradeBindingLocked(
	target peer.ID,
) (directUpgradeAttemptBinding, bool) {
	binding, ok := n.directUpgradeBindings[target]
	if ok {
		delete(n.directUpgradeBindings, target)
	}
	return binding, ok
}

func (n *MobileNode) isDirectUpgradeBindingCurrentLocked(
	binding directUpgradeAttemptBinding,
) bool {
	return binding.hostInstanceID != "" &&
		binding.hostInstanceID == n.hostInstanceID &&
		binding.connectionAttemptID != "" &&
		binding.connectionAttemptID == n.activeTargetAttemptID &&
		binding.targetPeerID != "" &&
		binding.targetPeerID == n.activeTargetAttemptPeerID
}

const directPathTraceTTL = 2 * time.Minute
const enableDirectPathDiagnostics = false

func directPathLogf(format string, args ...any) {
	if !enableDirectPathDiagnostics {
		return
	}
	fmt.Printf("[DirectPathDiag] %s\n", fmt.Sprintf(format, args...))
}

func directPathTraceAgeMillis(tsUnix int64) int64 {
	if tsUnix <= 0 {
		return -1
	}
	ts := time.Unix(0, tsUnix)
	return time.Since(ts).Milliseconds()
}

func (n *MobileNode) clearDirectPathTraceLocked() {
	n.lastHolePunchPeerID = ""
	n.lastHolePunchSuccess = false
	n.lastHolePunchAtUnix = 0
	n.lastDirectDialPeerID = ""
	n.lastDirectDialSuccess = false
	n.lastDirectDialAtUnix = 0
	n.activeDirectPathPeerID = ""
	n.activeDirectPathSource = ""
	n.activeDirectPathRemote = ""
	n.lastPathEventTargetID = ""
	n.lastPathEventPrimary = ""
	n.lastPathEventRemote = ""
	n.lastPathEventStatus = ""
	n.lastPathEventIssue = ""
	n.lastPathEventDetail = ""
	n.lastPathEventTrigger = ""
	n.lastPathEventAtUnix = 0
}

func (n *MobileNode) clearDirectPathTraceForPeerLocked(target peer.ID) {
	if target == "" {
		return
	}
	targetPeerID := target.String()
	if n.lastHolePunchPeerID == targetPeerID {
		n.lastHolePunchPeerID = ""
		n.lastHolePunchSuccess = false
		n.lastHolePunchAtUnix = 0
	}
	if n.lastDirectDialPeerID == targetPeerID {
		n.lastDirectDialPeerID = ""
		n.lastDirectDialSuccess = false
		n.lastDirectDialAtUnix = 0
	}
	if n.activeDirectPathPeerID == targetPeerID {
		n.activeDirectPathPeerID = ""
		n.activeDirectPathSource = ""
		n.activeDirectPathRemote = ""
	}
	delete(n.directUpgradeBindings, target)
	if n.lastPathEventTargetID == targetPeerID {
		n.lastPathEventTargetID = ""
		n.lastPathEventPrimary = ""
		n.lastPathEventRemote = ""
		n.lastPathEventStatus = ""
		n.lastPathEventIssue = ""
		n.lastPathEventDetail = ""
		n.lastPathEventTrigger = ""
		n.lastPathEventAtUnix = 0
	}
}

type hostLifecycleToken struct {
	marker byte
}

type mobileHolePunchTracer struct {
	node               *MobileNode
	hostLifecycleToken *hostLifecycleToken
}

type directUpgradeRelayRetention uint8

const (
	noRelayRetentionDecision directUpgradeRelayRetention = iota
	retainRelayForServiceFallback
)

// Go can prove that libp2p opened a direct connection, but it cannot prove that
// the local HTTP proxy is usable over that connection. Keep the relay as a
// make-before-break fallback; relay lifecycle remains host-owned.
func decideDirectUpgradeRelayRetention(directCount, relayCount int) directUpgradeRelayRetention {
	if directCount > 0 && relayCount > 0 {
		return retainRelayForServiceFallback
	}
	return noRelayRetentionDecision
}

// classifyHolePunchProtocolError keeps the bridge diagnostic free of raw
// multiaddrs while preserving the receiver-side reason for a DCUtR reset.
func classifyHolePunchProtocolError(errText string) string {
	lower := strings.ToLower(errText)
	switch {
	case strings.Contains(lower, "don't have any public addresses"),
		strings.Contains(lower, "rejecting hole punch request"):
		return "no_public_address"
	case strings.Contains(lower, "received hole punch stream"):
		return "non_relay_stream"
	case strings.Contains(lower, "error attaching stream"),
		strings.Contains(lower, "reserving memory"):
		return "resource_rejected"
	case strings.Contains(lower, "expected connect message to contain"):
		return "missing_observed_address"
	case strings.Contains(lower, "expected connect message"):
		return "unexpected_connect"
	case strings.Contains(lower, "failed to read message from initiator"):
		return "protocol_read_failed"
	case strings.Contains(lower, "failed to write connect message"):
		return "protocol_write_failed"
	case strings.Contains(lower, "stream reset"):
		return "remote_stream_reset"
	default:
		return "unknown"
	}
}

func summarizeHolePunchCandidateAddrs(addrs []string) string {
	var ipv4Count, ipv6Count, tcpCount, quicCount int
	ids := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		canonical := strings.TrimSpace(addr)
		if canonical == "" {
			continue
		}
		switch {
		case strings.Contains(canonical, "/ip4/"):
			ipv4Count++
		case strings.Contains(canonical, "/ip6/"):
			ipv6Count++
		}
		if strings.Contains(canonical, "/tcp/") {
			tcpCount++
		}
		if strings.Contains(canonical, "/quic-v1") {
			quicCount++
		}
		digest := sha256.Sum256([]byte(canonical))
		ids = append(ids, fmt.Sprintf("%x", digest[:6]))
	}
	sort.Strings(ids)
	return fmt.Sprintf(
		"count=%d ipv4=%d ipv6=%d tcp=%d quic=%d ids=%v",
		len(ids),
		ipv4Count,
		ipv6Count,
		tcpCount,
		quicCount,
		ids,
	)
}

func classifyHolePunchEndError(errText string) string {
	lower := strings.ToLower(strings.TrimSpace(errText))
	switch {
	case lower == "":
		return "none"
	case strings.Contains(lower, "timeout"), strings.Contains(lower, "deadline exceeded"):
		return "timeout"
	case strings.Contains(lower, "stream reset"), strings.Contains(lower, "connection reset"):
		return "stream_reset"
	case strings.Contains(lower, "context canceled"), strings.Contains(lower, "context cancelled"):
		return "cancelled"
	case strings.Contains(lower, "network is unreachable"), strings.Contains(lower, "no route to host"):
		return "no_route"
	default:
		return "unknown"
	}
}

func (t *mobileHolePunchTracer) Trace(evt *holepunch.Event) {
	if t == nil || t.node == nil || evt == nil {
		return
	}

	var observationBinding directUpgradeAttemptBinding
	shouldObserve := false
	func() {
		t.node.mu.Lock()
		defer t.node.mu.Unlock()
		if t.node.hostLifecycleToken != t.hostLifecycleToken {
			directPathLogf("holepunch event ignored for stale host lifecycle")
			return
		}

		remotePeerID := ""
		if evt.Remote != "" {
			remotePeerID = evt.Remote.String()
		}

		switch evt.Type {
		case holepunch.StartHolePunchEvtT:
			startEvt, ok := evt.Evt.(*holepunch.StartHolePunchEvt)
			if !ok {
				return
			}
			binding, bound := t.node.bindDirectUpgradeLocked(evt.Remote)
			logConnectTrace(
				"holepunch",
				"start: peer=%s attempt=%s bound=%t candidates={%s} rtt_ms=%d",
				remotePeerID,
				binding.connectionAttemptID,
				bound,
				summarizeHolePunchCandidateAddrs(startEvt.RemoteAddrs),
				startEvt.RTT.Milliseconds(),
			)
		case holepunch.HolePunchAttemptEvtT:
			attemptEvt, ok := evt.Evt.(*holepunch.HolePunchAttemptEvt)
			if !ok {
				return
			}
			binding, bound := t.node.directUpgradeBindings[evt.Remote]
			logConnectTrace(
				"holepunch",
				"attempt: peer=%s attempt=%s bound=%t ordinal=%d",
				remotePeerID,
				binding.connectionAttemptID,
				bound,
				attemptEvt.Attempt,
			)
		case holepunch.EndHolePunchEvtT:
			hpEvt, ok := evt.Evt.(*holepunch.EndHolePunchEvt)
			if !ok {
				return
			}
			t.node.lastHolePunchPeerID = remotePeerID
			t.node.lastHolePunchSuccess = hpEvt.Success
			t.node.lastHolePunchAtUnix = evt.Timestamp
			binding, bound := t.node.takeDirectUpgradeBindingLocked(evt.Remote)
			reason := classifyHolePunchEndError(hpEvt.Error)
			if !hpEvt.Success && reason == "none" {
				reason = "unknown"
			}
			logConnectTrace(
				"holepunch",
				"end: peer=%s attempt=%s bound=%t success=%t elapsed_ms=%d reason=%s",
				remotePeerID,
				binding.connectionAttemptID,
				bound,
				hpEvt.Success,
				hpEvt.EllapsedTime.Milliseconds(),
				reason,
			)
			if hpEvt.Success && bound {
				if !t.node.isDirectUpgradeBindingCurrentLocked(binding) {
					directPathLogf(
						"holepunch_success ignored stale attempt=%s remotePeer=%s",
						binding.connectionAttemptID,
						remotePeerID,
					)
					return
				}
				t.node.emitTransportStateForAttemptLocked(
					binding.targetPeerID,
					"connected",
					"none",
					"",
					"holepunch_success",
					binding.connectionAttemptID,
				)
				observationBinding = binding
				shouldObserve = true
			}
		case holepunch.DirectDialEvtT:
			directEvt, ok := evt.Evt.(*holepunch.DirectDialEvt)
			if !ok {
				return
			}
			t.node.lastDirectDialPeerID = remotePeerID
			t.node.lastDirectDialSuccess = directEvt.Success
			t.node.lastDirectDialAtUnix = evt.Timestamp
			directPathLogf(
				"direct_dial remotePeer=%s success=%t err=%s peerstore=%s unattributed=true",
				remotePeerID,
				directEvt.Success,
				directEvt.Error,
				formatMultiaddrs(t.node.h.Peerstore().Addrs(evt.Remote)),
			)
			// go-libp2p exposes only a direct-dial result callback, not an
			// observation-start callback. It therefore cannot be tied safely to an
			// attempt after a newer transaction has started. Keep it diagnostic; a
			// later transaction-scoped snapshot may project an actually open path.
		case holepunch.ProtocolErrorEvtT:
			protocolEvt, ok := evt.Evt.(*holepunch.ProtocolErrorEvt)
			if !ok {
				return
			}
			logConnectTrace(
				"holepunch",
				"协议接收失败: peer=%s class=%s",
				remotePeerID,
				classifyHolePunchProtocolError(protocolEvt.Error),
			)
		}
	}()

	if shouldObserve {
		t.node.scheduleDirectUpgradeObservation(
			evt.Remote,
			"holepunch_success",
			observationBinding,
		)
	}
}

func classifyTransportIssue(err error) (issue string, detail string) {
	if err == nil {
		return "none", ""
	}
	if errors.Is(err, errRelayReconnectCoolingDown) {
		return "relayUnavailable", "relay_cooldown"
	}

	errStr := err.Error()
	lower := strings.ToLower(errStr)

	switch {
	case strings.Contains(errStr, "NO_RESERVATION"):
		return "nasOffline", "no_reservation"
	case strings.Contains(lower, "rate limit"):
		return "relayUnavailable", "rate_limit"
	case strings.Contains(lower, "目标节点不可达"):
		return "targetUnavailable", "target_unreachable"
	case strings.Contains(lower, "连接中继失败"):
		return "relayUnavailable", "relay_connect_failed"
	default:
		return "unknown", "connect_failed"
	}
}

func pathRank(primary string) int {
	switch primary {
	case "direct_lan":
		return 4
	case "direct_holepunch":
		return 3
	case "direct_public":
		return 2
	case "relay":
		return 1
	default:
		return 0
	}
}

func (n *MobileNode) nextConnectTraceLocked() string {
	n.connectSequence++
	return fmt.Sprintf("goconn#%d", n.connectSequence)
}

func logConnectTrace(trace string, format string, args ...any) {
	prefix := "[doConnect]"
	if strings.TrimSpace(trace) != "" {
		prefix = "[" + trace + "]"
	}
	fmt.Printf("%s %s\n", prefix, fmt.Sprintf(format, args...))
}

// StartHostResult 启动主机的返回结果（gomobile 兼容）
type StartHostResult struct {
	PeerID         string // 节点 PeerID
	PrivKeyBytes   []byte // 私钥字节（仅当 Go 端生成时有值，Flutter 需要保存）
	IsNewKey       bool   // 是否是新生成的私钥
	P2pPort        int    // 节点监听端口（TCP 和 UDP/QUIC 统一使用同一端口）
	HostInstanceID string // 本次 StartHost 生命周期的连接事务 host identity
}

// ConnectionCommandAckV1 confirms acceptance or rejection of a v1 command.
// A successful cancellation is not terminal proof; the matching path event is.
type ConnectionCommandAckV1 struct {
	SchemaVersion       int
	HostInstanceID      string
	ConnectionAttemptID string
	Accepted            bool
	Terminal            bool
	Reason              string
}

// NewMobileNode 会创建一个新的节点实例.
func NewMobileNode() *MobileNode {
	// 开启 libp2p 详细日志
	// 建议只开启关键模块，否则日志太多会刷屏
	os.Setenv("GOLOG_LOG_LEVEL", "relay=debug,swarm2=debug,basichost=debug,net/identify=debug,p2p/protocol/identify=debug,p2p/protocol/holepunch=debug,observedaddrs=debug,autonat=debug")

	ctx, cancel := context.WithCancel(context.Background())
	node := &MobileNode{
		ctx:                ctx,
		cancel:             cancel,
		relayReconnectGate: newRelayReconnectGate(relayReconnectCooldown),
		pathEventEpoch:     pathEventEpochCounter.Add(1),
		pathEventQueue:     make(chan queuedPathEvent, pathEventQueueCapacity),
	}
	go node.runPathEventDispatcher()
	return node
}

// StartHost 仅启动 libp2p 主机，不进行连接.
// privKeyBytes: 如果提供，将用于创建libp2p主机；否则将生成新的随机密钥.
// 返回 StartHostResult，包含 PeerID 和私钥（如果是新生成的）
func (n *MobileNode) StartHost(privKeyBytes []byte) (result *StartHostResult, err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("StartHost", r)
			result = nil
			err = fmt.Errorf("StartHost panic: %v", r)
		}
	}()
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()

	// ========== 强制引用，防止 gomobile DCE ==========
	// holepunch
	_ = holepunch.ErrClosed
	_ = holepunch.Protocol
	_ = holepunch.StreamTimeout
	_ = holepunch.ErrHolePunchActive

	// identify - 关键！用于交换 observed addresses
	_ = identify.ID
	_ = identify.HasConsistentTransport

	// autonatv2 - 关键！用于检测公网 IP:Port
	_ = autonatv2.ServiceName
	_ = autonatv2.ErrNoPeers
	_, _ = autonatv2.New(nil)

	// circuitv2/client
	_ = client.StreamTimeout
	_ = client.DialTimeout
	_ = client.DialRelayTimeout
	_ = client.HopTagWeight

	// A Flutter hot restart only reattaches the bridge capability. Rebuilding
	// the live host here would drop streams, relay reservations, and the v1
	// event identity even though the process-level node is still healthy.
	n.mu.RLock()
	existingHost := n.h
	existingHostID := n.hostInstanceID
	existingPort := n.tcpPort
	n.mu.RUnlock()
	if existingHost != nil && existingHostID != "" {
		return &StartHostResult{
			PeerID:         existingHost.ID().String(),
			IsNewKey:       false,
			P2pPort:        existingPort,
			HostInstanceID: existingHostID,
		}, nil
	}

	var _ = holepunch.Protocol // 这一行必须和 NewHost 在同一个 .go 文件
	var _ = autonatv2.ServiceName

	// 处理私钥：Flutter 传入则使用，否则生成新的
	var privKey crypto.PrivKey
	var newPrivKeyBytes []byte
	isNewKey := false

	if len(privKeyBytes) > 0 {
		// 使用 Flutter 传入的私钥
		var err error
		privKey, err = ParsePrivateKey(privKeyBytes)
		if err != nil {
			return nil, fmt.Errorf("私钥解析失败: %v", err)
		}
		fmt.Println("使用 Flutter 传入的私钥")
	} else {
		// 生成新私钥
		var err error
		privKey, _, err = crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("生成私钥失败: %v", err)
		}
		// 序列化私钥，返回给 Flutter 保存
		newPrivKeyBytes, err = crypto.MarshalPrivateKey(privKey)
		if err != nil {
			return nil, fmt.Errorf("序列化私钥失败: %v", err)
		}
		isNewKey = true
		fmt.Println("生成新私钥，Flutter 需要保存")
	}

	// 获取默认中继地址
	relayAddrInfo := getDefaultRelayAddrInfo()
	resourceManager, err := newMobileResourceManager(relayAddrInfo)
	if err != nil {
		return nil, fmt.Errorf("创建移动端资源管理器失败: %w", err)
	}

	// Use the shared multiaddr interface view. Its Android implementation uses
	// anet through the local go-multiaddr fork; other platforms use net.
	localIP := getCurrentLANIPFromInterfaces()
	setCurrentLANIP(localIP)
	fmt.Printf("[StartHost] 当前内网 IP: %s\n", localIP)

	// 随机选择可用端口（TCP 和 UDP 统一使用同一端口）
	p2pPort := findAvailablePortDual()
	tcpPort := p2pPort
	udpPort := p2pPort
	fmt.Printf("[StartHost] 选择统一端口: %d (TCP+UDP)\n", p2pPort)

	// Bind each transport once on the wildcard address. AddrsFactory advertises
	// the platform-derived LAN IP, so binding that concrete IP too only conflicts
	// with the same TCP/UDP port during network refreshes.
	listenerAddrs := buildWildcardListenerAddrs(tcpPort, udpPort)
	listenAddrs := make([]string, 0, len(listenerAddrs))
	for _, addr := range listenerAddrs {
		listenAddrs = append(listenAddrs, addr.String())
	}
	fmt.Printf("[StartHost] 监听地址: %v\n", listenAddrs)

	hostLifecycleToken := &hostLifecycleToken{}
	opts := []libp2p.Option{
		libp2p.Identity(privKey),
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.ResourceManager(resourceManager),
		libp2p.EnableAutoRelayWithStaticRelays([]peer.AddrInfo{relayAddrInfo}),
		libp2p.EnableHolePunching(
			holepunch.WithTracer(&mobileHolePunchTracer{node: n, hostLifecycleToken: hostLifecycleToken}),
		),

		libp2p.EnableAutoNATv2(),
		libp2p.ForceReachabilityPrivate(),
		libp2p.AddrsFactory(func(addrs []multiaddr.Multiaddr) []multiaddr.Multiaddr {
			publicAddrMu.RLock()
			logEnabled := enableAddrsFactoryLog
			publicAddrMu.RUnlock()
			currentLANIP := getCurrentLANIP()
			removedLocalAddrs := make([]string, 0)
			injectedLocalAddrs := make([]string, 0)
			// The factory is called by libp2p while a host is being constructed.
			// Its input already contains the listener addresses, so reading n.h here
			// would race a later host lifecycle replacement.
			listenerState := getListenerTransportState(addrs, nil, tcpPort, udpPort)

			if logEnabled {
				fmt.Printf("[AddrsFactory] 当前 LAN IP: %s\n", currentLANIP)
				fmt.Printf("[AddrsFactory] 当前监听快照: %s\n", listenerState.DebugString())
			}

			result := make([]multiaddr.Multiaddr, 0, len(addrs)+4)

			// 1. 保留非本地私网的地址；本地私网地址统一由当前 LAN IP 重建，避免残留旧 Wi-Fi IP。
			for _, addr := range addrs {
				s := addr.String()
				if strings.Contains(s, "/ip4/127.0.0.1/") && !strings.Contains(s, "p2p-circuit") {
					continue
				}
				if shouldReplaceLocalListenerAddr(addr, tcpPort, udpPort) {
					if logEnabled {
						removedLocalAddrs = append(removedLocalAddrs, s)
					}
					continue
				}
				result = append(result, addr)
			}

			// 2. 重新注入当前网络环境下的 LAN 地址。
			if currentLANIP != "" {
				for _, port := range listenerState.TCPPorts {
					if ma, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/tcp/%d", currentLANIP, port)); err == nil {
						if !containsAddr(result, ma) {
							result = append(result, ma)
							if logEnabled {
								injectedLocalAddrs = append(injectedLocalAddrs, ma.String())
							}
						}
					}
				}
				for _, port := range listenerState.QUICPorts {
					if ma, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", currentLANIP, port)); err == nil {
						if !containsAddr(result, ma) {
							result = append(result, ma)
							if logEnabled {
								injectedLocalAddrs = append(injectedLocalAddrs, ma.String())
							}
						}
					}
				}
			}

			// 3. 不再手工拼接公网直连地址。
			// Android 上通过独立 socket 得到的 STUN/HTTP 结果无法稳定映射到 libp2p
			// 实际使用的传输 socket，错误的外部地址比没有更糟。跨网直连候选统一交给
			// libp2p 自身的 observed addr / relay 机制学习。

			if logEnabled {
				fmt.Printf("[AddrsFactory] 已移除旧 LAN 地址: %v\n", removedLocalAddrs)
				fmt.Printf("[AddrsFactory] 已注入新 LAN 地址: %v\n", injectedLocalAddrs)
			}

			return result
		}),
	}

	// Build the host without n.mu. lifecycleMu prevents Stop or another
	// StartHost from overlapping this external operation.
	hostCtx, hostCancel := context.WithCancel(context.Background())
	h, err := libp2p.New(opts...)
	if err != nil {
		hostCancel()
		_ = resourceManager.Close()
		return nil, fmt.Errorf("创建主机失败: %v", err)
	}

	// Publish the complete lifecycle snapshot atomically after construction.
	n.mu.Lock()
	if n.h != nil || n.hostInstanceID != "" {
		n.mu.Unlock()
		hostCancel()
		_ = h.Close()
		return nil, fmt.Errorf("host lifecycle changed while creating a new host")
	}
	previousCancel := n.cancel
	n.h = h
	n.ctx = hostCtx
	n.cancel = hostCancel
	n.hostLifecycleToken = hostLifecycleToken
	n.tcpPort = tcpPort
	n.udpPort = udpPort
	n.resetTransportContractForNewHostLocked()
	hostInstanceID := n.hostInstanceID
	n.mu.Unlock()
	if previousCancel != nil {
		previousCancel()
	}

	fmt.Printf("App Host 启动成功. 节点ID: %s\n", h.ID().String())
	for _, addr := range h.Addrs() {
		fmt.Printf("节点监听地址: %s\n", addr.String())
	}

	n.registerNetworkDiagnostics(h)
	n.registerEventBusDiagnostics(h, hostCtx)

	fmt.Printf("=== 协议检查开始 ===\n")
	protocols := h.Mux().Protocols()
	fmt.Printf("libp2p支持的协议总数: %d\n", len(protocols))

	for i, p := range protocols {
		protocolStr := string(p)
		fmt.Printf("[%d] %s\n", i+1, protocolStr)

		if protocolStr == "/libp2p/dcutr" {
			logger.Info("*** 找到DCUtR协议 ***")
		}
	}

	// 注册 StreamHandler（接收 NAS 主动推送的消息）
	n.registerStreamHandlers(h)

	return &StartHostResult{
		PeerID:         h.ID().String(),
		PrivKeyBytes:   newPrivKeyBytes,
		IsNewKey:       isNewKey,
		P2pPort:        p2pPort,
		HostInstanceID: hostInstanceID,
	}, nil
}

// ConnectToRelay 连接到 NAS（可选指定中继地址）
// relayAddr 为空则使用默认中继地址；nasPeerID 必填
func (n *MobileNode) ConnectToRelay(relayAddr string, nasPeerID string) (ok bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("ConnectToRelay", r)
			ok = false
			err = fmt.Errorf("ConnectToRelay panic: %v", r)
		}
	}()
	ok, err = n.doConnect(relayAddr, nasPeerID, false)
	return ok, err
}

// 删除 ConnectToRelayWithAddr：逻辑已合并入 ConnectToRelay

// 删除 Reconnect：统一使用 ReconnectToRelay

// ReconnectToRelay 重连到 NAS（可选指定中继地址与目标）
// relayAddr 为空则使用默认中继；nasPeerID 为空则使用当前已配置的目标
func (n *MobileNode) ReconnectToRelay(relayAddr string, nasPeerID string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("ReconnectToRelay", r)
			err = fmt.Errorf("ReconnectToRelay panic: %v", r)
		}
	}()
	n.mu.RLock()
	hasTarget := n.targetPeer.ID != ""
	currTarget := n.targetPeer.ID.String()
	n.mu.RUnlock()
	if strings.TrimSpace(nasPeerID) == "" {
		if !hasTarget {
			return fmt.Errorf("没有可重连的目标节点")
		}
		nasPeerID = currTarget
	}
	_, err = n.doConnect(relayAddr, nasPeerID, true)
	return err
}

// ClearPublicAddrCache 保留给旧桥接层兼容。
func (n *MobileNode) ClearPublicAddrCache() {
	fmt.Println("ClearPublicAddrCache: no-op")
}

func refreshListenAddrsOnly(
	h host.Host,
	tcpPort int,
	udpPort int,
	trace string,
	beforeLANIP string,
	resolveLANIP func() string,
) error {
	return refreshListenAddrsOnlyWith(
		h,
		tcpPort,
		udpPort,
		trace,
		beforeLANIP,
		resolveLANIP,
		refreshConcreteLANListeners,
	)
}

func refreshListenAddrsOnlyWith(
	h host.Host,
	tcpPort int,
	udpPort int,
	trace string,
	beforeLANIP string,
	resolveLANIP func() string,
	refreshListeners func(host.Host, int, int, string) error,
) error {
	beforeAdvertised := h.Addrs()
	beforeLocalAdvertised := filterLocalAdvertisedListenerAddrs(beforeAdvertised, tcpPort, udpPort)
	fmt.Printf("[RefreshListenAddrs] 旧 LAN IP: %s\n", beforeLANIP)

	currentAddrs := h.Network().ListenAddresses()
	fmt.Printf("[RefreshListenAddrs] 当前监听地址: %v\n", currentAddrs)
	fmt.Printf(
		"[RefreshListenAddrs] 准备同步真实监听集合与地址广播；当前监听地址数量: %d\n",
		len(currentAddrs),
	)
	for i, addr := range currentAddrs {
		fmt.Printf("[RefreshListenAddrs] 监听[%d]: %s\n", i, addr.String())
	}
	listenerState := getListenerTransportState(currentAddrs, h, tcpPort, udpPort)
	fmt.Printf("[RefreshListenAddrs] 当前监听快照: %s\n", listenerState.DebugString())
	logLocalAddrDiagnosticsForHost(trace, "before_listener_soft_reset", h, tcpPort, udpPort)

	if err := refreshListeners(h, tcpPort, udpPort, trace); err != nil {
		return fmt.Errorf("refresh listener baseline: %w", err)
	}
	logLocalAddrDiagnosticsForHost(trace, "after_listener_soft_reset", h, tcpPort, udpPort)

	// Listener recovery only restores wildcard sockets. Resolve the Android
	// interface address afterwards so a slow reset cannot publish the IP that
	// belonged to the network at method entry.
	localIP := resolveLANIP()
	setCurrentLANIP(localIP)
	fmt.Printf("[RefreshListenAddrs] anet 完成时内网 IP: %s\n", localIP)
	fmt.Printf("[RefreshListenAddrs] 新 LAN IP: %s\n", getCurrentLANIP())

	afterAdvertised := h.Addrs()
	afterLocalAdvertised := filterLocalAdvertisedListenerAddrs(afterAdvertised, tcpPort, udpPort)
	addedLocal, removedLocal := diffStringSets(afterLocalAdvertised, beforeLocalAdvertised)
	fmt.Printf("[RefreshListenAddrs] 刷新前本地广播地址: %v\n", beforeLocalAdvertised)
	fmt.Printf("[RefreshListenAddrs] 刷新后本地广播地址: %v\n", afterLocalAdvertised)
	fmt.Printf("[RefreshListenAddrs] 新增的本地广播地址: %v\n", addedLocal)
	fmt.Printf("[RefreshListenAddrs] 被清理的旧本地广播地址: %v\n", removedLocal)
	fmt.Printf("[RefreshListenAddrs] 刷新后完整广播地址: %s\n", formatMultiaddrs(afterAdvertised))
	if err := emitAdvertisedAddrUpdate(h, beforeAdvertised, afterAdvertised); err != nil {
		return fmt.Errorf("publish advertised address update: %w", err)
	}
	logLocalAddrDiagnosticsForHost(trace, "after_refresh_complete", h, tcpPort, udpPort)
	return nil
}

// hasUsableTargetConnection keeps relay-only state from being mistaken for a
// usable NAS path. A circuit relay is limited but still valid when it owns an
// actual target connection.
func hasUsableTargetConnection(connectedness network.Connectedness, connCount int) bool {
	return connCount > 0 &&
		(connectedness == network.Connected || connectedness == network.Limited)
}

// IsConnected 检查是否已连接到目标节点
func (n *MobileNode) IsConnected() (connected bool) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("IsConnected", r)
			connected = false
		}
	}()
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.h == nil || n.targetPeer.ID == "" {
		return false
	}
	network := n.h.Network()
	return hasUsableTargetConnection(
		network.Connectedness(n.targetPeer.ID),
		len(network.ConnsToPeer(n.targetPeer.ID)),
	)
}

// RefreshListenAddrs 刷新监听地址（网络变化时调用）
// 获取当前内网 IP，动态添加新的监听地址
// 用于 WiFi 断开重连后重新监听新的内网 IP
func (n *MobileNode) RefreshListenAddrs() (err error) {
	return n.refreshListenAddrs(false)
}

// RefreshListenAddrsForNetworkChange refreshes advertised addresses and
// rotates only the wildcard TCP listener. The host and established
// connections remain alive while the TCP reuseport dialer is rebuilt for the
// new Android network generation.
func (n *MobileNode) RefreshListenAddrsForNetworkChange() (err error) {
	return n.refreshListenAddrs(true)
}

func (n *MobileNode) refreshListenAddrs(rebindTCP bool) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("RefreshListenAddrs", r)
			err = fmt.Errorf("RefreshListenAddrs panic: %v", r)
		}
	}()
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()
	n.mu.RLock()
	h := n.h
	tcpPort := n.tcpPort
	udpPort := n.udpPort
	n.mu.RUnlock()

	if h == nil {
		return fmt.Errorf("节点未启动")
	}

	if tcpPort == 0 || udpPort == 0 {
		return fmt.Errorf("端口未初始化")
	}

	beforeLANIP := getCurrentLANIP()
	refreshListeners := refreshConcreteLANListeners
	if rebindTCP {
		refreshListeners = refreshConcreteLANListenersForNetworkChange
	}
	if err := refreshListenAddrsOnlyWith(
		h,
		tcpPort,
		udpPort,
		"refresh_listen_addrs",
		beforeLANIP,
		getCurrentLANIPFromInterfaces,
		refreshListeners,
	); err != nil {
		return err
	}

	return nil
}

// ConnectionInfo 连接信息结构体（gomobile 兼容）
type ConnectionInfo struct {
	// 连接类型: "disconnected", "relay", "direct_lan", "direct_holepunch", "direct_public"
	Type              string
	PrimaryPath       string
	DirectPathSource  string
	AvailablePathMask int
	ProxyRunning      bool
	// 远端地址（用于判断连接类型）
	RemoteAddr string
	// 是否通过中继
	IsRelay bool
	// 是否是内网直连
	IsLan bool
	// 连接状态: "Connected", "Limited", "NotConnected"
	Connectedness string
	// 诊断字段
	RelayPeerID           string
	RelayConnectedness    string
	RelayAddrCount        int
	TargetPeerID          string
	TargetConnectedness   string
	TargetAddrCount       int
	TargetConnCount       int
	LastHolePunchSuccess  bool
	LastHolePunchAtUnix   int64
	LastDirectDialSuccess bool
	LastDirectDialAtUnix  int64
	ConnectionIssue       string
	ConnectionIssueDetail string
	LastEventTrigger      string
	LastEventAtUnix       int64
	DebugSummary          string
}

func connectednessToString(c network.Connectedness) string {
	switch c {
	case network.Connected:
		return "Connected"
	case network.Limited:
		return "Limited"
	default:
		return "NotConnected"
	}
}

func (n *MobileNode) connectionDebugSummaryLocked() string {
	if n.h == nil {
		return "host=nil"
	}

	hostAddrs := formatMultiaddrs(n.h.Addrs())
	listenAddrs := formatMultiaddrs(n.h.Network().ListenAddresses())
	listenerState := getListenerTransportState(nil, n.h, n.tcpPort, n.udpPort).DebugString()
	allAddrs := "[]"
	reachableAddrs := "[]"
	unreachableAddrs := "[]"
	unknownAddrs := "[]"
	if bh, ok := n.h.(*basichost.BasicHost); ok {
		allAddrs = formatMultiaddrs(bh.AllAddrs())
		reachable, unreachable, unknown := bh.ConfirmedAddrs()
		reachableAddrs = formatMultiaddrs(reachable)
		unreachableAddrs = formatMultiaddrs(unreachable)
		unknownAddrs = formatMultiaddrs(unknown)
	}
	relayPeerID := ""
	relayConnectedness := "NotConnected"
	relayAddrCount := 0
	relayPeerstoreAddrs := "[]"
	if n.relayPeer.ID != "" {
		relayPeerID = n.relayPeer.ID.String()
		relayConnectedness = connectednessToString(n.h.Network().Connectedness(n.relayPeer.ID))
		relayAddrs := n.h.Peerstore().Addrs(n.relayPeer.ID)
		relayAddrCount = len(relayAddrs)
		relayPeerstoreAddrs = formatMultiaddrs(relayAddrs)
	}

	targetPeerID := ""
	targetConnectedness := "NotConnected"
	targetAddrCount := 0
	targetConnCount := 0
	targetConnRemotes := "[]"
	targetPeerstoreAddrs := "[]"
	if n.targetPeer.ID != "" {
		targetPeerID = n.targetPeer.ID.String()
		targetConnectedness = connectednessToString(n.h.Network().Connectedness(n.targetPeer.ID))
		targetAddrs := n.h.Peerstore().Addrs(n.targetPeer.ID)
		targetAddrCount = len(targetAddrs)
		targetPeerstoreAddrs = formatMultiaddrs(targetAddrs)
		targetConns := n.h.Network().ConnsToPeer(n.targetPeer.ID)
		targetConnCount = len(targetConns)
		targetConnRemotes = formatConnRemotes(targetConns)
	}

	relayConnRemotes := "[]"
	if n.relayPeer.ID != "" {
		relayConnRemotes = formatConnRemotes(n.h.Network().ConnsToPeer(n.relayPeer.ID))
	}

	return fmt.Sprintf(
		"hostAddrs=%s allAddrs=%s listenAddrs=%s listenerState=%s confirmedReachable=%s confirmedUnreachable=%s confirmedUnknown=%s relayPeer=%s relayConn=%s relayAddrCount=%d relayAddrs=%s relayConns=%s targetPeer=%s targetConn=%s targetAddrCount=%d targetAddrs=%s targetConnCount=%d targetConns=%s hpPeer=%s hpSuccess=%t directDialPeer=%s directDialSuccess=%t",
		hostAddrs,
		allAddrs,
		listenAddrs,
		listenerState,
		reachableAddrs,
		unreachableAddrs,
		unknownAddrs,
		relayPeerID,
		relayConnectedness,
		relayAddrCount,
		relayPeerstoreAddrs,
		relayConnRemotes,
		targetPeerID,
		targetConnectedness,
		targetAddrCount,
		targetPeerstoreAddrs,
		targetConnCount,
		targetConnRemotes,
		n.lastHolePunchPeerID,
		n.lastHolePunchSuccess,
		n.lastDirectDialPeerID,
		n.lastDirectDialSuccess,
	)
}

func formatConnRemotes(conns []network.Conn) string {
	if len(conns) == 0 {
		return "[]"
	}
	remotes := make([]string, 0, len(conns))
	for _, conn := range conns {
		if conn == nil || conn.RemoteMultiaddr() == nil {
			continue
		}
		remotes = append(remotes, conn.RemoteMultiaddr().String())
	}
	if len(remotes) == 0 {
		return "[]"
	}
	return "[" + strings.Join(remotes, ", ") + "]"
}

func connDirectionToString(dir network.Direction) string {
	switch dir {
	case network.DirInbound:
		return "inbound"
	case network.DirOutbound:
		return "outbound"
	default:
		return "unknown"
	}
}

func classifyConnRemote(addr multiaddr.Multiaddr) string {
	if addr == nil {
		return "unknown"
	}
	remote := addr.String()
	if strings.Contains(remote, "p2p-circuit") {
		return "relay"
	}
	if ip, err := manet.ToIP(addr); err == nil {
		if ip.IsPrivate() {
			return "direct_lan"
		}
		return "direct_public"
	}
	return "direct_unknown"
}

// targetPathSnapshot is the single transport truth projection for the target
// peer. It is derived only from currently open libp2p connections, never from
// peerstore candidates or a past hole-punch tracer event.
type targetPathSnapshot struct {
	primaryPath       string
	remoteAddr        string
	availablePathMask int
}

func deriveTargetPathSnapshot(remoteAddrs []multiaddr.Multiaddr) targetPathSnapshot {
	snapshot := targetPathSnapshot{primaryPath: "disconnected"}
	var relayAddr, lanAddr, directAddr string

	for _, remoteAddr := range remoteAddrs {
		if remoteAddr == nil {
			continue
		}
		switch classifyConnRemote(remoteAddr) {
		case "relay":
			if relayAddr == "" {
				relayAddr = remoteAddr.String()
			}
		case "direct_lan":
			if lanAddr == "" {
				lanAddr = remoteAddr.String()
			}
		default:
			if directAddr == "" {
				directAddr = remoteAddr.String()
			}
		}
	}

	if lanAddr != "" {
		snapshot.availablePathMask |= 1
	}
	if directAddr != "" {
		snapshot.availablePathMask |= 2
	}
	if relayAddr != "" {
		snapshot.availablePathMask |= 4
	}

	switch {
	case lanAddr != "":
		snapshot.primaryPath = "direct_lan"
		snapshot.remoteAddr = lanAddr
	case directAddr != "":
		snapshot.primaryPath = "direct_public"
		snapshot.remoteAddr = directAddr
	case relayAddr != "":
		snapshot.primaryPath = "relay"
		snapshot.remoteAddr = relayAddr
	}

	return snapshot
}

func describeConn(conn network.Conn) string {
	if conn == nil {
		return "conn=nil"
	}
	localAddr := ""
	remoteAddr := ""
	if conn.LocalMultiaddr() != nil {
		localAddr = conn.LocalMultiaddr().String()
	}
	if conn.RemoteMultiaddr() != nil {
		remoteAddr = conn.RemoteMultiaddr().String()
	}
	return fmt.Sprintf(
		"peer=%s dir=%s class=%s local=%s remote=%s",
		conn.RemotePeer(),
		connDirectionToString(conn.Stat().Direction),
		classifyConnRemote(conn.RemoteMultiaddr()),
		localAddr,
		remoteAddr,
	)
}

func (n *MobileNode) logObservedPeerConnChange(event string, conn network.Conn) {
	if n == nil || conn == nil {
		return
	}

	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.h == nil {
		return
	}

	peerID := conn.RemotePeer()
	isTarget := n.targetPeer.ID != "" && peerID == n.targetPeer.ID
	isRelay := n.relayPeer.ID != "" && peerID == n.relayPeer.ID
	if !isTarget && !isRelay {
		return
	}

	role := "target"
	if isRelay {
		role = "relay"
	}

	fmt.Printf(
		"[ConnWatch] event=%s role=%s %s summary=%s\n",
		event,
		role,
		describeConn(conn),
		n.connectionDebugSummaryLocked(),
	)
}

func (n *MobileNode) registerNetworkDiagnostics(h host.Host) {
	if n == nil || h == nil || h.Network() == nil {
		return
	}

	h.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(_ network.Network, conn network.Conn) {
			// libp2p 可能在 Connect 流程内部同步触发该回调。
			// 这里如果直接取 n.mu 的读锁，可能与 doConnect 持有的写锁相互阻塞。
			// 诊断日志不应影响连接流程，因此异步输出。
			go n.logObservedPeerConnChange("connected", conn)
		},
		DisconnectedF: func(_ network.Network, conn network.Conn) {
			go n.logObservedPeerConnChange("disconnected", conn)
		},
	})
}

func (n *MobileNode) registerEventBusDiagnostics(h host.Host, hostCtx context.Context) {
	if n == nil || h == nil || hostCtx == nil {
		return
	}

	bus := h.EventBus()
	if bus == nil {
		return
	}

	sub, err := bus.Subscribe([]any{
		new(event.EvtPeerIdentificationCompleted),
		new(event.EvtPeerIdentificationFailed),
		new(event.EvtLocalAddressesUpdated),
	})
	if err != nil {
		fmt.Printf("[EventBusDiag] subscribe failed: %v\n", err)
		return
	}

	go func() {
		defer sub.Close()
		for {
			select {
			case <-hostCtx.Done():
				return
			case raw, ok := <-sub.Out():
				if !ok {
					return
				}
				switch evt := raw.(type) {
				case event.EvtPeerIdentificationCompleted:
					remote := ""
					if evt.Conn != nil && evt.Conn.RemoteMultiaddr() != nil {
						remote = evt.Conn.RemoteMultiaddr().String()
					}
					fmt.Printf(
						"[EventBusDiag] identify_completed peer=%s remote=%s observed=%s listenAddrs=%s protocols=%d agent=%s protocolVersion=%s\n",
						evt.Peer,
						remote,
						formatObservedAddr(evt.ObservedAddr),
						formatMultiaddrs(evt.ListenAddrs),
						len(evt.Protocols),
						evt.AgentVersion,
						evt.ProtocolVersion,
					)
				case event.EvtPeerIdentificationFailed:
					fmt.Printf("[EventBusDiag] identify_failed peer=%s reason=%v\n", evt.Peer, evt.Reason)
				case event.EvtLocalAddressesUpdated:
					fmt.Printf(
						"[EventBusDiag] local_addrs_updated diffs=%t current=%s removed=%s\n",
						evt.Diffs,
						formatUpdatedAddresses(evt.Current),
						formatUpdatedAddresses(evt.Removed),
					)
				}
			}
		}
	}()
}

func formatObservedAddr(addr multiaddr.Multiaddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

func formatUpdatedAddresses(addrs []event.UpdatedAddress) string {
	if len(addrs) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(addrs))
	for _, item := range addrs {
		if item.Address == nil {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s(%s)", item.Address.String(), addrActionToString(item.Action)))
	}
	if len(parts) == 0 {
		return "[]"
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func addrActionToString(action event.AddrAction) string {
	switch action {
	case event.Added:
		return "added"
	case event.Maintained:
		return "maintained"
	case event.Removed:
		return "removed"
	default:
		return "unknown"
	}
}

func logLocalAddrDiagnosticsForHost(trace string, stage string, h host.Host, tcpPort int, udpPort int) {
	if h == nil || h.Network() == nil {
		logConnectTrace(trace, "local addr diag[%s]: host unavailable", stage)
		return
	}

	hostAddrs := multiaddr.Unique(h.Addrs())
	listenAddrs := multiaddr.Unique(h.Network().ListenAddresses())
	listenerState := getListenerTransportState(nil, h, tcpPort, udpPort)

	allAddrs := []multiaddr.Multiaddr(nil)
	reachable := []multiaddr.Multiaddr(nil)
	unreachable := []multiaddr.Multiaddr(nil)
	unknown := []multiaddr.Multiaddr(nil)
	if bh, ok := h.(*basichost.BasicHost); ok {
		allAddrs = multiaddr.Unique(bh.AllAddrs())
		reachable, unreachable, unknown = bh.ConfirmedAddrs()
		reachable = multiaddr.Unique(reachable)
		unreachable = multiaddr.Unique(unreachable)
		unknown = multiaddr.Unique(unknown)
	}

	addedVsHost, missingVsHost := diffMultiaddrs(allAddrs, hostAddrs)
	logConnectTrace(
		trace,
		"local addr diag[%s]: listenerState=%s listenAddrs=%s hostAddrs=%s allAddrs=%s allMinusHost=%s hostMinusAll=%s confirmedReachable=%s confirmedUnreachable=%s confirmedUnknown=%s",
		stage,
		listenerState.DebugString(),
		formatMultiaddrs(listenAddrs),
		formatMultiaddrs(hostAddrs),
		formatMultiaddrs(allAddrs),
		formatMultiaddrs(addedVsHost),
		formatMultiaddrs(missingVsHost),
		formatMultiaddrs(reachable),
		formatMultiaddrs(unreachable),
		formatMultiaddrs(unknown),
	)
}

func (n *MobileNode) logLocalAddrDiagnosticsLocked(trace string, stage string) {
	if n == nil {
		logConnectTrace(trace, "local addr diag[%s]: node unavailable", stage)
		return
	}
	logLocalAddrDiagnosticsForHost(trace, stage, n.h, n.tcpPort, n.udpPort)
}

func formatMultiaddrs(addrs []multiaddr.Multiaddr) string {
	if len(addrs) == 0 {
		return "[]"
	}
	values := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		values = append(values, addr.String())
	}
	if len(values) == 0 {
		return "[]"
	}
	return "[" + strings.Join(values, ", ") + "]"
}

func isRecentTrace(tsUnix int64) bool {
	if tsUnix <= 0 {
		return false
	}
	ts := time.Unix(0, tsUnix)
	return time.Since(ts) <= directPathTraceTTL
}

func (n *MobileNode) resolveDirectPathSourceLocked(target peer.ID) string {
	if target == "" {
		return "unknown"
	}

	targetPeerID := target.String()
	if n.activeDirectPathPeerID == targetPeerID &&
		(n.activeDirectPathSource == "holepunch" || n.activeDirectPathSource == "direct_dial") {
		return n.activeDirectPathSource
	}

	if n.lastHolePunchSuccess &&
		n.lastHolePunchPeerID == targetPeerID &&
		isRecentTrace(n.lastHolePunchAtUnix) {
		return "holepunch"
	}

	if n.lastDirectDialSuccess &&
		n.lastDirectDialPeerID == targetPeerID &&
		isRecentTrace(n.lastDirectDialAtUnix) {
		return "direct_dial"
	}

	return "unknown"
}

func (n *MobileNode) rememberDirectPathSourceLocked(target peer.ID, remoteAddr string, source string) {
	if target == "" {
		return
	}
	if source != "holepunch" && source != "direct_dial" {
		return
	}
	n.activeDirectPathPeerID = target.String()
	n.activeDirectPathSource = source
	n.activeDirectPathRemote = remoteAddr
}

// primaryPathForDirectSource preserves the difference between a confirmed
// DCUtR result and a direct connection whose origin cannot be proven.
func primaryPathForDirectSource(source string) string {
	if source == "holepunch" {
		return "direct_holepunch"
	}
	return "direct_public"
}

func (n *MobileNode) logConnectionSnapshot(prefix string) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	fmt.Printf("%s %s\n", prefix, n.connectionDebugSummaryLocked())
}

// LogTargetConnSnapshot 输出当前目标 peer 连接快照，供 Flutter 心跳前后诊断使用。
func (n *MobileNode) LogTargetConnSnapshot(prefix string) {
	if strings.TrimSpace(prefix) == "" {
		prefix = "[TargetConnSnapshot]"
	}
	n.logConnectionSnapshot(prefix)
}

func (n *MobileNode) getConnectionInfoLocked() *ConnectionInfo {
	info := &ConnectionInfo{
		Type:                  "disconnected",
		PrimaryPath:           "disconnected",
		DirectPathSource:      "unknown",
		AvailablePathMask:     0,
		ProxyRunning:          n.proxySrv != nil,
		RemoteAddr:            "",
		IsRelay:               false,
		IsLan:                 false,
		Connectedness:         "NotConnected",
		RelayConnectedness:    "NotConnected",
		TargetConnectedness:   "NotConnected",
		ConnectionIssue:       n.lastPathEventIssue,
		ConnectionIssueDetail: n.lastPathEventDetail,
		LastEventTrigger:      n.lastPathEventTrigger,
		LastEventAtUnix:       n.lastPathEventAtUnix,
		DebugSummary:          "host=nil",
	}

	if n.h == nil {
		return info
	}

	if n.relayPeer.ID != "" {
		info.RelayPeerID = n.relayPeer.ID.String()
		info.RelayConnectedness = connectednessToString(n.h.Network().Connectedness(n.relayPeer.ID))
		info.RelayAddrCount = len(n.h.Peerstore().Addrs(n.relayPeer.ID))
	}

	if n.targetPeer.ID == "" {
		info.DebugSummary = n.connectionDebugSummaryLocked()
		return info
	}

	info.TargetPeerID = n.targetPeer.ID.String()
	info.TargetConnectedness = connectednessToString(n.h.Network().Connectedness(n.targetPeer.ID))
	info.TargetAddrCount = len(n.h.Peerstore().Addrs(n.targetPeer.ID))
	info.LastHolePunchSuccess = n.lastHolePunchSuccess && n.lastHolePunchPeerID == info.TargetPeerID
	info.LastHolePunchAtUnix = n.lastHolePunchAtUnix
	info.LastDirectDialSuccess = n.lastDirectDialSuccess && n.lastDirectDialPeerID == info.TargetPeerID
	info.LastDirectDialAtUnix = n.lastDirectDialAtUnix
	info.ConnectionIssue = n.lastPathEventIssue
	info.ConnectionIssueDetail = n.lastPathEventDetail
	info.LastEventTrigger = n.lastPathEventTrigger
	info.LastEventAtUnix = n.lastPathEventAtUnix

	// A peerstore candidate or a relay-server connection is not a target path.
	// Project path state from the target's currently open libp2p connections.
	network := n.h.Network()
	connectedness := network.Connectedness(n.targetPeer.ID)
	info.Connectedness = connectednessToString(connectedness)
	conns := network.ConnsToPeer(n.targetPeer.ID)
	info.TargetConnCount = len(conns)
	if !hasUsableTargetConnection(connectedness, len(conns)) {
		info.DebugSummary = n.connectionDebugSummaryLocked()
		return info
	}

	remoteAddrs := make([]multiaddr.Multiaddr, 0, len(conns))
	for _, conn := range conns {
		if conn != nil && conn.RemoteMultiaddr() != nil {
			remoteAddrs = append(remoteAddrs, conn.RemoteMultiaddr())
		}
	}
	path := deriveTargetPathSnapshot(remoteAddrs)

	switch path.primaryPath {
	case "direct_lan":
		info.Type = "direct_lan"
		info.RemoteAddr = path.remoteAddr
		info.IsLan = true
	case "direct_public":
		info.DirectPathSource = n.resolveDirectPathSourceLocked(n.targetPeer.ID)
		if info.DirectPathSource == "unknown" &&
			n.activeDirectPathPeerID == info.TargetPeerID &&
			n.activeDirectPathRemote == path.remoteAddr &&
			(n.activeDirectPathSource == "holepunch" || n.activeDirectPathSource == "direct_dial") {
			info.DirectPathSource = n.activeDirectPathSource
		}
		info.Type = primaryPathForDirectSource(info.DirectPathSource)
		info.RemoteAddr = path.remoteAddr
		n.rememberDirectPathSourceLocked(n.targetPeer.ID, path.remoteAddr, info.DirectPathSource)
	case "relay":
		info.Type = "relay"
		info.RemoteAddr = path.remoteAddr
		info.IsRelay = true
	}

	info.PrimaryPath = info.Type
	info.AvailablePathMask = path.availablePathMask

	info.DebugSummary = n.connectionDebugSummaryLocked()
	directPathLogf(
		"path=%s source=%s remote=%s relayConn=%s targetConn=%s hpSuccess=%t directSuccess=%t hostAddrs=%s",
		info.PrimaryPath,
		info.DirectPathSource,
		info.RemoteAddr,
		info.RelayConnectedness,
		info.TargetConnectedness,
		info.LastHolePunchSuccess,
		info.LastDirectDialSuccess,
		formatMultiaddrs(n.h.Addrs()),
	)
	logger.Debugf("[GetConnectionInfo] 类型: %s, 远端: %s", info.Type, info.RemoteAddr)
	return info
}

// GetConnectionInfo 获取当前与目标节点的连接信息
// 用于判断是 LAN 直连、打洞直连还是中继连接
func (n *MobileNode) GetConnectionInfo() (info *ConnectionInfo) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("GetConnectionInfo", r)
			info = &ConnectionInfo{
				Type:                "disconnected",
				PrimaryPath:         "disconnected",
				DirectPathSource:    "unknown",
				Connectedness:       "NotConnected",
				RelayConnectedness:  "NotConnected",
				TargetConnectedness: "NotConnected",
				DebugSummary:        fmt.Sprintf("panic: %v", r),
			}
		}
	}()
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.getConnectionInfoLocked()
}

// proxyPortFallbackAttempts 端口冲突时的最大尝试次数
const proxyPortFallbackAttempts = 5

// StartProxy 会启动本地HTTP代理服务器.
// proxyPort: 首选本地监听端口. 如果被占用，会自动尝试后续端口.
// 返回实际绑定的端口号.
func (n *MobileNode) StartProxy(proxyPort int) (actualPort int, err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("StartProxy", r)
			actualPort = 0
			err = fmt.Errorf("StartProxy panic: %v", r)
		}
	}()
	// Proxy ownership is part of the real host lifecycle. Serializing here
	// prevents a concurrent StartProxy from recreating a listener after Stop has
	// already completed its one proxy shutdown pass.
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()

	n.mu.RLock()
	hostRunning := n.h != nil && n.hostInstanceID != ""
	n.mu.RUnlock()
	if !hostRunning {
		return 0, fmt.Errorf("proxy requires a running host")
	}

	n.proxyMu.Lock()
	defer n.proxyMu.Unlock()

	n.mu.RLock()
	existingProxyPort := n.proxyActualPort
	proxyRunning := n.proxySrv != nil
	n.mu.RUnlock()
	if proxyRunning {
		fmt.Println("Proxy already started")
		return existingProxyPort, nil
	}

	// 尝试绑定端口，如果被占用则递增尝试
	var listener net.Listener
	boundPort := 0
	for i := 0; i < proxyPortFallbackAttempts; i++ {
		candidatePort := proxyPort + i
		addr := fmt.Sprintf("127.0.0.1:%d", candidatePort)
		listener, err = net.Listen("tcp", addr)
		if err == nil {
			tcpAddr, ok := listener.Addr().(*net.TCPAddr)
			if !ok || tcpAddr.Port <= 0 {
				_ = listener.Close()
				return 0, fmt.Errorf("proxy listener did not expose a TCP port")
			}
			boundPort = tcpAddr.Port
			if i > 0 {
				fmt.Printf("[Proxy] 首选端口 %d 被占用，使用备选端口: %d\n", proxyPort, boundPort)
			}
			break
		}
		if strings.Contains(err.Error(), "address already in use") {
			fmt.Printf("[Proxy] 端口 %d 被占用，尝试下一个...\n", candidatePort)
			continue
		}
		// 非端口占用的错误，直接返回
		return 0, fmt.Errorf("proxy 端口绑定失败: %w", err)
	}
	if listener == nil {
		return 0, fmt.Errorf("proxy 端口绑定失败: 端口 %d-%d 均被占用", proxyPort, proxyPort+proxyPortFallbackAttempts-1)
	}

	// 构造本地 HTTP 代理服务器，配置合理的超时以提升健壮性
	server := &http.Server{
		ReadTimeout:  30 * time.Second,  // 读取请求头/体超时
		WriteTimeout: 120 * time.Second, // 写响应体超时（允许长传输）
		IdleTimeout:  90 * time.Second,  // 空闲连接超时
		ConnState: func(c net.Conn, st http.ConnState) {
			// HTTP 请求连接生命周期监控（非中继通道状态）
			switch st {
			case http.StateNew:
				fmt.Printf("[Proxy] 新请求连接: %s\n", c.RemoteAddr())
			case http.StateClosed:
				fmt.Printf("[Proxy] 请求连接关闭: %s\n", c.RemoteAddr())
			}
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.handleProxyRequest(w, r)
		}),
	}
	n.mu.Lock()
	// proxyMu makes this a defensive check for future callers that may publish
	// a proxy without using StartProxy.
	if n.proxySrv != nil {
		existingPort := n.proxyActualPort
		n.mu.Unlock()
		_ = listener.Close()
		return existingPort, nil
	}
	n.proxyActualPort = boundPort
	n.proxySrv = server
	n.mu.Unlock()

	fmt.Printf("[Proxy] 启动成功，监听端口: %d\n", boundPort)

	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			fmt.Printf("Proxy server failed: %v\n", err)
		}
	}()
	return boundPort, nil
}

// StopProxy 仅停止本地 HTTP 代理，不影响主机与会话
func (n *MobileNode) StopProxy() (err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("StopProxy", r)
			err = fmt.Errorf("StopProxy panic: %v", r)
		}
	}()
	n.proxyMu.Lock()
	defer n.proxyMu.Unlock()

	n.mu.Lock()
	server := n.proxySrv
	n.proxySrv = nil
	n.proxyActualPort = 0
	n.mu.Unlock()
	if server == nil {
		return nil
	}
	fmt.Println("关闭 HTTP 代理服务器...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		fmt.Printf("优雅关闭代理超时，强制关闭: %v\n", err)
		_ = server.Close()
	}
	fmt.Println("HTTP 代理已停止")
	return nil
}

// 处理代理请求
func (n *MobileNode) handleProxyRequest(w http.ResponseWriter, r *http.Request) {
	requestStart := time.Now()
	// 使用读锁，允许并发读取共享状态
	n.mu.RLock()
	if n.h == nil {
		n.mu.RUnlock()
		http.Error(w, "node not started", http.StatusServiceUnavailable)
		return
	}
	h := n.h
	targetPeer := n.targetPeer
	n.mu.RUnlock()

	if targetPeer.ID == "" {
		n.logConnectionSnapshot("[Proxy] target peer 未设置")
		http.Error(w, "Target peer not set. Please connect to NAS first.", http.StatusServiceUnavailable)
		return
	}

	// 从header中获取协议名字，如果为空则默认/wxb_http
	proto := r.Header.Get("stream-protocol")
	if proto == "" {
		proto = "/wxb_http"
	}

	//stream-protocol 是客户端告诉代理"用哪个协议"，代理读取后就不需要再保留了，删掉可以：

	//避免泄露内部实现细节
	//防止下游服务误解这个头
	//保持请求头干净
	r.Header.Del("stream-protocol")

	rid := time.Now().UnixNano()
	traceID := strings.TrimSpace(r.Header.Get("x-upload-trace-id"))
	fmt.Printf("Proxying request rid=%d trace=%s %s %s to protocol %s\n", rid, traceID, r.Method, r.URL.Path, proto)

	openStart := time.Now()
	stream, err := n.openStreamWithRecovery(h, targetPeer, proto, rid, r.ContentLength)
	if err != nil {
		n.logConnectionSnapshot(fmt.Sprintf("[Proxy] open stream 失败 rid=%d", rid))
		http.Error(w, fmt.Sprintf("failed to open stream: %v", err), http.StatusBadGateway)
		return
	}
	openDone := time.Now()
	defer func() { _ = stream.Close() }()

	// 取消超时限制（大文件传输）
	stream.SetDeadline(time.Time{})

	// fmt.Printf("stream流程 1开始写流 rid=%d Method=%s Path=%s ContentLength=%d\n", rid, r.Method, r.URL.Path, r.ContentLength)

	writeStart := time.Now()
	if err := r.Write(stream); err != nil {
		fmt.Printf("Failed to write request rid=%d: %v\n", rid, err)
		http.Error(w, fmt.Sprintf("failed to write request: %v", err), http.StatusBadGateway)
		return
	}
	writeDone := time.Now()
	// fmt.Printf("stream流程 2结束写流 rid=%d\n", rid)

	// A stale relay stream must not keep the controlled connection probe waiting
	// behind Flutter's client timeout. Do not apply this short budget to business
	// requests or uploads.
	responseHeaderTimeout := proxyResponseHeaderTimeout(r.Method, r.URL.Path)
	stream.SetReadDeadline(time.Now().Add(responseHeaderTimeout))

	// fmt.Printf("stream流程 3开始读取响应 rid=%d...\n", rid)
	respStart := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(stream), r)
	if err != nil && shouldRecoverProxyResponseHeader(r.Method, r.URL.Path, r.ContentLength, err) {
		fmt.Printf("[Proxy] rid=%d 响应头前传输失败，安全请求执行一次受控恢复: %v\n", rid, err)
		failedConn := stream.Conn()
		_ = stream.Close()
		if retireFailedDirectConnForProxyFallback(h, targetPeer.ID, failedConn) {
			n.emitProxyRelayFallbackObservation(h, targetPeer.ID)
		}
		retryStream, retryResp, retryErr := n.retryProxyResponseHeader(
			h,
			targetPeer,
			proto,
			r,
			rid,
			responseHeaderTimeout,
		)
		if retryErr == nil {
			stream = retryStream
			resp = retryResp
			err = nil
			writeDone = time.Now()
			respStart = writeDone
			fmt.Printf("[Proxy] rid=%d 响应头恢复重试成功\n", rid)
		} else {
			err = fmt.Errorf("response header recovery failed after initial error %v: %w", err, retryErr)
		}
	}
	if err != nil {
		fmt.Printf(
			"[Proxy] response header failed rid=%d method=%s path=%s wait_ms=%d budget_ms=%d err=%v\n",
			rid,
			r.Method,
			r.URL.Path,
			time.Since(respStart).Milliseconds(),
			responseHeaderTimeout.Milliseconds(),
			err,
		)
		http.Error(w, fmt.Sprintf("failed to read response: %v", err), http.StatusBadGateway)
		return
	}
	respHeaderDone := time.Now()
	// fmt.Printf("stream流程 4结束读取响应 rid=%d status=%s\n", rid, resp.Status)
	defer resp.Body.Close()

	// Never forward connection-scoped headers from the libp2p stream to the
	// local HTTP client. ResponseWriter owns framing and keep-alive semantics.
	copyProxyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)

	// 复制响应体
	//响应体拷贝缓冲
	buf := make([]byte, 128*1024) // 128KB
	bodyCopyStart := time.Now()
	writtenBodyBytes, copyErr := io.CopyBuffer(w, resp.Body, buf)
	bodyCopyDone := time.Now()
	if copyErr != nil {
		fmt.Printf("响应体拷贝失败 rid=%d err=%v\n", rid, copyErr)
	}
	fmt.Printf(
		"[UploadTrace][Proxy] rid=%d trace=%s method=%s path=%s proto=%s req_bytes=%d resp_status=%d resp_bytes=%d open_ms=%d write_req_ms=%d wait_resp_hdr_ms=%d copy_resp_body_ms=%d roundtrip_ms=%d total_ms=%d\n",
		rid,
		traceID,
		r.Method,
		r.URL.Path,
		proto,
		r.ContentLength,
		resp.StatusCode,
		writtenBodyBytes,
		openDone.Sub(openStart).Milliseconds(),
		writeDone.Sub(writeStart).Milliseconds(),
		respHeaderDone.Sub(respStart).Milliseconds(),
		bodyCopyDone.Sub(bodyCopyStart).Milliseconds(),
		bodyCopyDone.Sub(writeStart).Milliseconds(),
		bodyCopyDone.Sub(requestStart).Milliseconds(),
	)
}

var proxyHopByHopResponseHeaders = map[string]struct{}{
	"connection":          {},
	"keep-alive":          {},
	"proxy-authenticate":  {},
	"proxy-authorization": {},
	"te":                  {},
	"trailer":             {},
	"transfer-encoding":   {},
	"upgrade":             {},
}

func copyProxyResponseHeaders(destination http.Header, source http.Header) {
	connectionTokens := make(map[string]struct{})
	for _, value := range source.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if name := strings.ToLower(strings.TrimSpace(token)); name != "" {
				connectionTokens[name] = struct{}{}
			}
		}
	}
	for name, values := range source {
		lowerName := strings.ToLower(name)
		if _, isHopByHop := proxyHopByHopResponseHeaders[lowerName]; isHopByHop {
			continue
		}
		if _, isConnectionScoped := connectionTokens[lowerName]; isConnectionScoped {
			continue
		}
		for _, value := range values {
			destination.Add(name, value)
		}
	}
}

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

// releaseRelayReservationOnHost closes a detached relay snapshot. Callers
// must remove it from MobileNode state before invoking this network I/O.
func releaseRelayReservationOnHost(h host.Host, relay peer.AddrInfo, trace string) {
	if h != nil && relay.ID != "" {
		logConnectTrace(trace, "正在释放中继连接...")
		if err := h.Network().ClosePeer(relay.ID); err != nil {
			logConnectTrace(trace, "断开中继连接时出错: %v", err)
		} else {
			logConnectTrace(trace, "已断开中继连接: %s", relay.ID)
		}
	}
}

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

// Stop stops the node and proxy.
func (n *MobileNode) Stop() {
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()

	fmt.Println("正在停止节点...")

	// Detach the lifecycle snapshot before waiting for an in-flight connection.
	// New commands now reject the missing host, while the old transaction is
	// cancelled through its independent attempt context below.
	n.mu.Lock()
	h := n.h
	target := n.targetPeer
	relay := n.relayPeer
	cancel := n.cancel
	n.h = nil
	n.targetPeer = peer.AddrInfo{}
	n.relayPeer = peer.AddrInfo{}
	n.clearDirectPathTraceLocked()
	n.hostInstanceID = ""
	n.hostLifecycleToken = nil
	n.activeTargetAttemptID = ""
	n.activeTargetAttemptPeerID = ""
	n.mu.Unlock()

	// Cancel before waiting for connectMu; otherwise a blocked libp2p dial can
	// delay process shutdown until its network timeout expires.
	n.CancelRelayAttempt()
	if cancel != nil {
		cancel()
	}

	// Wait until the cancelled connection transaction has stopped using the
	// detached host before closing its network resources.
	n.connectMu.Lock()
	defer n.connectMu.Unlock()

	// 1. The proxy has an independent lifecycle lock and never waits under n.mu.
	if err := n.StopProxy(); err != nil {
		fmt.Printf("关闭 HTTP 代理时出错: %v\n", err)
	}

	// 2. Release relay and target resources using the detached host snapshot.
	if h != nil && relay.ID != "" {
		logConnectTrace("stop", "正在释放中继连接...")
		if err := h.Network().ClosePeer(relay.ID); err != nil {
			logConnectTrace("stop", "断开中继连接时出错: %v", err)
		}
	}
	if h != nil && target.ID != "" {
		fmt.Printf("断开与 %s 的连接...\n", target.ID)
		if err := h.Network().ClosePeer(target.ID); err != nil {
			fmt.Printf("断开目标节点连接时出错: %v\n", err)
		}
	}

	// 3. Close the detached host outside n.mu.
	if h != nil {
		fmt.Println("关闭 libp2p 主机...")
		if err := h.Close(); err != nil {
			fmt.Printf("关闭主机时出错: %v\n", err)
		}
	}

	fmt.Println("节点已完全停止")
}

// DisconnectTarget 仅断开与当前 target 的底层连接，保持 host 和 relay 状态不变。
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

// forceDisconnectPeer 彻底断开与指定节点的所有连接
// 比 ClosePeer 更可靠：先清地址阻止自动重连，再逐条关闭连接，最后验证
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

	// 1. 逐条关闭所有连接（比 ClosePeer 更可控）
	conns := netw.ConnsToPeer(peerID)
	logConnectTrace(trace, "forceDisconnectPeer: start peer=%s connectedness=%s conns=%d", peerID, connectednessToString(netw.Connectedness(peerID)), len(conns))
	for _, conn := range conns {
		conn.Close()
	}

	// 2. 验证：如果还有残留连接（竞态），再关一次
	remaining := netw.ConnsToPeer(peerID)
	if len(remaining) > 0 {
		logConnectTrace(trace, "forceDisconnectPeer: %s 残留连接 %d 条，二次清理", peerID, len(remaining))
		for _, conn := range remaining {
			conn.Close()
		}
	}

	logConnectTrace(trace, "forceDisconnectPeer: %s 清理完成 connectedness=%s conns=%d",
		peerID,
		connectednessToString(netw.Connectedness(peerID)),
		len(netw.ConnsToPeer(peerID)),
	)

	// 3. 等待连接断开，确保所有连接已关闭
	// time.Sleep(peerDisconnectTimeout)
}

func shouldCloseTargetConnForNetworkTransition(remoteAddr multiaddr.Multiaddr) bool {
	return classifyConnRemote(remoteAddr) != "relay"
}

// closeStaleDirectTargetConnsOnHost invalidates connections bound to the old
// radio while preserving an already usable circuit path to the same target.
// The caller can then replace peerstore candidates and confirm the target over
// relay without creating an application-induced all-path outage.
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

func (n *MobileNode) scheduleDirectUpgradeObservation(
	targetPeerID peer.ID,
	reason string,
	binding directUpgradeAttemptBinding,
) {
	if n == nil || targetPeerID == "" {
		return
	}
	n.mu.RLock()
	hostCtx := n.ctx
	n.mu.RUnlock()

	go func() {
		if hostCtx != nil {
			select {
			case <-time.After(directUpgradeObservationDelay):
			case <-hostCtx.Done():
				return
			}
		} else {
			time.Sleep(directUpgradeObservationDelay)
		}
		n.observeDirectUpgrade(targetPeerID, reason, binding)
	}()
}

func (n *MobileNode) observeDirectUpgrade(
	targetPeerID peer.ID,
	reason string,
	binding directUpgradeAttemptBinding,
) {
	if n == nil || targetPeerID == "" {
		return
	}

	n.mu.Lock()
	trace := n.nextConnectTraceLocked()
	h := n.h
	currentTarget := n.targetPeer.ID
	bindingCurrent := n.isDirectUpgradeBindingCurrentLocked(binding)
	n.mu.Unlock()

	if h == nil || currentTarget == "" || currentTarget != targetPeerID || !bindingCurrent {
		logConnectTrace(trace, "直连升级观察跳过: target 或 attempt 已变化 current=%s scheduled=%s attempt=%s reason=%s", currentTarget, targetPeerID, binding.connectionAttemptID, reason)
		return
	}

	netw := h.Network()
	if netw == nil {
		logConnectTrace(trace, "直连升级观察跳过: network unavailable target=%s reason=%s", targetPeerID, reason)
		return
	}

	conns := netw.ConnsToPeer(targetPeerID)
	if len(conns) == 0 {
		logConnectTrace(trace, "直连升级观察跳过: 当前无 target 连接 target=%s reason=%s", targetPeerID, reason)
		return
	}

	relayConns := make([]network.Conn, 0, len(conns))
	directConns := make([]network.Conn, 0, len(conns))
	for _, conn := range conns {
		if conn == nil || conn.RemoteMultiaddr() == nil {
			continue
		}
		if strings.Contains(conn.RemoteMultiaddr().String(), "p2p-circuit") {
			relayConns = append(relayConns, conn)
			continue
		}
		directConns = append(directConns, conn)
	}

	if len(directConns) == 0 {
		logConnectTrace(trace, "直连升级观察: 尚无直连承载 target=%s reason=%s conns=%s", targetPeerID, reason, formatConnRemotes(conns))
		return
	}
	if len(relayConns) == 0 {
		logConnectTrace(trace, "直连升级观察: 已无 relay 承载 target=%s reason=%s conns=%s", targetPeerID, reason, formatConnRemotes(conns))
		return
	}

	if decideDirectUpgradeRelayRetention(len(directConns), len(relayConns)) == retainRelayForServiceFallback {
		logConnectTrace(trace, "直连升级观察: 保留 relay 作为服务验证前的回退承载 target=%s reason=%s relayConns=%s directConns=%s",
			targetPeerID,
			reason,
			formatConnRemotes(relayConns),
			formatConnRemotes(directConns),
		)
	}
}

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

	if err := h.Connect(connectCtx, targetPeerAddrInfo); err != nil {
		return err
	}

	return nil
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

	// A non-forced reconnect to the same NAS must be make-before-break. Dart
	// hot restart reattaches the native host and starts a fresh transaction, but
	// that must not tear down a still-usable direct path just to create relay
	// candidates. A real target change is the only non-forced replacement case.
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

// shouldReconnectRelayForForcedTransaction only evaluates libp2p's coarse
// connectedness. A forced network transaction must additionally verify that
// the socket is bound to the current local address.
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

// parseRelayAddrInfo 解析中继地址字符串为 AddrInfo
// 若 relayAddr 为空则返回默认中继地址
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

// doConnect 统一的连接流程（支持指定中继与目标）
// 参数说明：
// - relayAddr: 中继地址（为空则使用默认中继）
// - nasPeerID: 目标 NAS 的 PeerID（为空则仅连接中继）
// - force: 是否开始新的网络代际事务（网络切换时必须 true）
//
// 阶梯式验证：每一步成功才进下一步
// ① 保留健康 relay，必要时 Connect(中继) → 中继连通了吗？
// ② Connect(NAS)                      → NAS 通过中继可达吗？
func (n *MobileNode) doConnect(relayAddr string, nasPeerID string, force bool) (ok bool, err error) {
	attemptCtx, attemptID := n.beginRelayAttempt()
	defer n.finishRelayAttempt(attemptID)
	return n.doConnectWithAttempt(relayAddr, nasPeerID, force, attemptCtx, "", attemptID)
}

func (n *MobileNode) doConnectWithAttempt(relayAddr string, nasPeerID string, force bool, attemptCtx context.Context, connectionAttemptID string, internalAttemptID uint64) (ok bool, err error) {
	n.connectMu.Lock()
	if err := attemptCtx.Err(); err != nil {
		n.connectMu.Unlock()
		return false, err
	}

	n.mu.Lock()
	trace := n.nextConnectTraceLocked()
	h := n.h
	hostInstanceID := n.hostInstanceID
	initialStatus := "connecting"
	if force {
		initialStatus = "reconnecting"
	}
	n.emitTransportStateForAttemptLocked(nasPeerID, initialStatus, "none", "", "connect_start", connectionAttemptID)
	n.mu.Unlock()

	defer func() {
		var handoff *queuedPathEvent
		n.mu.Lock()
		if n.h == h {
			if err == nil && ok && connectionAttemptID != "" {
				targetPeerID, decodeErr := peer.Decode(nasPeerID)
				if decodeErr != nil || !n.isTargetAttemptCurrentLocked(h, targetPeerID, connectionAttemptID) {
					ok = false
					err = context.Canceled
				}
			}
			if err != nil {
				if errors.Is(err, context.Canceled) {
					if connectionAttemptID == "" || n.claimRelayAttemptCancellationTerminal(internalAttemptID) {
						handoff = n.emitTransportStateForAttemptLocked(nasPeerID, "cancelled", "none", "", "connect_cancelled", connectionAttemptID)
						n.clearActiveTargetAttemptIfCurrentLocked(connectionAttemptID)
					}
				} else {
					issue, detail := classifyTransportIssue(err)
					handoff = n.emitTransportStateForAttemptLocked(nasPeerID, "disconnected", issue, detail, "connect_failed", connectionAttemptID)
					n.clearActiveTargetAttemptIfCurrentLocked(connectionAttemptID)
				}
			} else if ok {
				n.emitTransportStateForAttemptLocked(nasPeerID, "connected", "none", "", "connect_complete", connectionAttemptID)
			}
		} else {
			// A host lifecycle replacement owns its own state boundary. Do not let
			// this old transaction publish an event for the new host.
		}
		n.mu.Unlock()

		// Reliable terminal delivery may wait for queue capacity. The completed
		// connection transaction must not retain the destructive side-effect lock
		// while the bridge catches up.
		n.connectMu.Unlock()
		if handoff != nil {
			n.enqueueTransportState(handoff.handler, handoff.event)
		}
	}()

	if h == nil {
		logConnectTrace(trace, "开始失败: 节点未启动")
		return false, fmt.Errorf("节点未启动，请先调用 StartHost")
	}
	netw := h.Network()
	if netw == nil {
		logConnectTrace(trace, "开始失败: libp2p network unavailable")
		return false, fmt.Errorf("libp2p network unavailable")
	}

	// 解析中继地址
	relayInfo, err := parseRelayAddrInfo(relayAddr)
	if err != nil {
		logConnectTrace(trace, "解析中继地址失败: %v", err)
		return false, err
	}
	n.mu.RLock()
	summary := n.connectionDebugSummaryLocked()
	if n.h == h {
		n.logLocalAddrDiagnosticsLocked(trace, "do_connect_start")
	}
	n.mu.RUnlock()
	logConnectTrace(trace, "开始: force=%v relay=%s nasPeerID=%s snapshot=%s", force, relayInfo.ID, nasPeerID, summary)

	// ======== 阶段 1：建立中继连接 ========
	logConnectTrace(trace, "阶段1 建立中继连接")

	if force {
		// 新网络代际必须丢弃旧 target/NAT 候选。只有仍绑定当前本地
		// 地址的 relay 才可复用；libp2p Connected 并不代表旧 radio
		// 上的 socket 在新网络中仍能承载 stream。
		currentLocalIP := getCurrentLANIPFromInterfaces()
		relayState := netw.Connectedness(relayInfo.ID)
		relayLocalAddrs := connLocalMultiaddrs(netw.ConnsToPeer(relayInfo.ID))
		reconnectRelay := shouldReconnectRelayForForcedTransactionOnNetwork(
			relayState,
			currentLocalIP,
			relayLocalAddrs,
		)
		logConnectTrace(
			trace,
			"强制模式：清理旧 target 候选并评估 relay relayConnectedness=%s currentLocalIP=%s relayLocalAddrs=%s reconnect=%t",
			connectednessToString(relayState),
			currentLocalIP,
			formatMultiaddrs(relayLocalAddrs),
			reconnectRelay,
		)

		n.mu.RLock()
		previousTarget := n.targetPeer.ID
		n.mu.RUnlock()
		if previousTarget != "" {
			logConnectTrace(trace, "强制模式：清理旧 target 直连并保留可用 circuit path target=%s", previousTarget)
			closedDirect := 0
			if err := n.runRelaySideEffectForAttempt(attemptCtx, internalAttemptID, func() {
				closedDirect, _ = closeStaleDirectTargetConnsOnHost(h, previousTarget, trace)
				clearPeerBackoffForHost(h, previousTarget)
			}); err != nil {
				return false, err
			}
			if closedDirect > 0 {
				n.mu.Lock()
				if n.isTargetAttemptCurrentLocked(h, previousTarget, connectionAttemptID) && n.targetPeer.ID == previousTarget {
					n.clearDirectPathTraceForPeerLocked(previousTarget)
				}
				n.mu.Unlock()
			}
		}

		if reconnectRelay {
			logConnectTrace(trace, "强制模式：relay 不属于当前网络或不可用，清理并重连 relay=%s", relayInfo.ID)
			if n.relayReconnectGate == nil {
				n.relayReconnectGate = newRelayReconnectGate(relayReconnectCooldown)
			}
			reconnectKey := hostScopedRecoveryKey(hostInstanceID, "relay", relayInfo.ID.String(), currentLocalIP)
			if err := n.relayReconnectGate.run(attemptCtx, reconnectKey, func(ctx context.Context) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := n.runRelaySideEffectForAttempt(ctx, internalAttemptID, func() {
					forceDisconnectPeerOnHost(h, relayInfo.ID, trace)
				}); err != nil {
					return err
				}
				if err := n.waitForPeerDisconnectedForAttempt(ctx, internalAttemptID, h, relayInfo.ID, trace, peerDisconnectTimeout); err != nil {
					return err
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				logConnectTrace(trace, "重新连接中继...")
				dialAttempt := 0
				return retryRelayDialWhileRouteIsBecomingReady(
					ctx,
					relayRouteReadinessAttempts,
					relayRouteReadinessDelay,
					func(dialCtx context.Context) error {
						dialAttempt++
						if err := n.runRelaySideEffectForAttempt(dialCtx, internalAttemptID, func() {
							clearPeerBackoffForHost(h, relayInfo.ID)
						}); err != nil {
							return err
						}
						dialErr := h.Connect(dialCtx, relayInfo)
						if isNetworkRouteBecomingReadyError(dialErr) && dialAttempt < relayRouteReadinessAttempts {
							logConnectTrace(trace, "新网络路由尚未就绪，保留当前事务并重试 relay attempt=%d/%d", dialAttempt, relayRouteReadinessAttempts)
						}
						return dialErr
					},
				)
			}); err != nil {
				logConnectTrace(trace, "连接中继失败: %v", err)
				return false, fmt.Errorf("连接中继失败: %w", err)
			}
			logConnectTrace(trace, "中继连接成功")
		} else {
			logConnectTrace(trace, "强制模式：保留健康 relay=%s，继续重建 target route", relayInfo.ID)
		}
	} else {
		// 非强制模式：先检查中继是否还活着
		connectedness := netw.Connectedness(relayInfo.ID)
		if shouldReconnectRelayForForcedTransaction(connectedness) {
			// 中继已断开，需要重连
			logConnectTrace(trace, "中继已断开 (connectedness=%s)，重新连接...", connectednessToString(connectedness))
			if err := n.runRelaySideEffectForAttempt(attemptCtx, internalAttemptID, func() {
				clearPeerBackoffForHost(h, relayInfo.ID)
			}); err != nil {
				return false, err
			}
			if err := h.Connect(attemptCtx, relayInfo); err != nil {
				logConnectTrace(trace, "连接中继失败: %v", err)
				return false, fmt.Errorf("连接中继失败: %v", err)
			}
			logConnectTrace(trace, "中继重连成功")
		} else {
			logConnectTrace(trace, "中继状态: %s", connectednessToString(connectedness))
		}
	}
	if err := attemptCtx.Err(); err != nil {
		return false, err
	}

	var relayTargetPeerID peer.ID
	if strings.TrimSpace(nasPeerID) != "" {
		relayTargetPeerID, err = peer.Decode(nasPeerID)
		if err != nil {
			return false, fmt.Errorf("解析NAS节点ID失败: %v", err)
		}
	}
	if err := n.commitRelayPeerForAttempt(h, relayTargetPeerID, relayInfo, connectionAttemptID); err != nil {
		return false, err
	}
	n.mu.Lock()
	summary = n.connectionDebugSummaryLocked()
	n.logLocalAddrDiagnosticsLocked(trace, "relay_ready")
	n.mu.Unlock()
	logConnectTrace(trace, "中继就绪 snapshot=%s", summary)

	// ======== 阶段 3：连接目标 NAS ========
	logConnectTrace(trace, "阶段3 连接目标 NAS")

	if strings.TrimSpace(nasPeerID) == "" {
		n.mu.RLock()
		if n.h == h {
			n.logLocalAddrDiagnosticsLocked(trace, "do_connect_complete_no_target")
			summary = n.connectionDebugSummaryLocked()
		}
		n.mu.RUnlock()
		logConnectTrace(trace, "完成（无目标）snapshot=%s", summary)
		return true, nil
	}

	targetPeerID, err := peer.Decode(nasPeerID)
	if err != nil {
		logConnectTrace(trace, "解析NAS节点ID失败: %v", err)
		return false, fmt.Errorf("解析NAS节点ID失败: %v", err)
	}

	if err := n.connectTargetViaRelay(attemptCtx, h, trace, relayInfo, targetPeerID, force, connectionAttemptID, internalAttemptID); err != nil {
		return false, err
	}

	n.mu.RLock()
	if n.h == h {
		n.logLocalAddrDiagnosticsLocked(trace, "do_connect_complete")
		summary = n.connectionDebugSummaryLocked()
	}
	n.mu.RUnlock()
	logConnectTrace(trace, "完成 snapshot=%s", summary)
	return true, nil
}

// GeneratePrivateKey 生成新的 Ed25519 私钥（供 Flutter 调用）
// 返回序列化后的私钥字节，Flutter 应将其安全存储
func GeneratePrivateKey() ([]byte, error) {
	priv, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("生成私钥失败: %v", err)
	}
	return crypto.MarshalPrivateKey(priv)
}

// ParsePrivateKey 解析私钥字节为 crypto.PrivKey
// 内部使用，处理 gomobile 内存对齐问题
func ParsePrivateKey(privKeyBytes []byte) (crypto.PrivKey, error) {
	if len(privKeyBytes) == 0 {
		return nil, fmt.Errorf("私钥为空")
	}
	// 复制到 Go 管理的内存，避免 gomobile 内存对齐问题
	keyData := make([]byte, len(privKeyBytes))
	copy(keyData, privKeyBytes)

	return crypto.UnmarshalPrivateKey(keyData)
}

// SetMessageHandler 设置消息回调处理器（Kotlin 层调用）
func (n *MobileNode) SetMessageHandler(handler MessageHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.msgHandler = handler
	fmt.Println("[StreamHandler] 消息回调处理器已设置")
}

// registerStreamHandlers 注册所有 StreamHandler
// 在 StartHost 成功后调用
func (n *MobileNode) registerStreamHandlers(h host.Host) {
	if h == nil {
		fmt.Println("[StreamHandler] Host 为空，无法注册 StreamHandler")
		return
	}

	// 注册 NasMsg 协议处理器
	h.SetStreamHandler(protocol.ID(ProtocolNasMsg), func(s network.Stream) {
		fmt.Printf("[StreamHandler] 收到入站流，协议: %s, 来自: %s\n", s.Protocol(), s.Conn().RemotePeer())
		go n.handleNasMsg(s)
	})

	fmt.Printf("[StreamHandler] 已注册协议: %s\n", ProtocolNasMsg)

	// 打印当前所有已注册的协议，便于调试
	protocols := h.Mux().Protocols()
	fmt.Printf("[StreamHandler] 当前已注册的协议总数: %d\n", len(protocols))
	for _, p := range protocols {
		if strings.Contains(string(p), "wxb") {
			fmt.Printf("[StreamHandler] - %s (自定义协议)\n", p)
		}
	}
}

// handleNasMsg 处理 NAS 推送的消息
// NAS 发送的是连续的 JSON 字节流，如：{"type":"a"}{"type":"b"}
func (n *MobileNode) handleNasMsg(s network.Stream) {
	remotePeer := s.Conn().RemotePeer()
	fmt.Printf("[NasMsg] ========== 开始处理来自 %s 的消息流 ==========\n", remotePeer)

	defer func() {
		s.Close()
		fmt.Printf("[NasMsg] ========== 与 %s 的连接已关闭 ==========\n", remotePeer)
	}()

	// 使用 json.Decoder 解析连续的 JSON 流
	decoder := json.NewDecoder(s)

	msgCount := 0
	for {
		// 解析下一个 JSON 对象
		var rawMsg json.RawMessage
		if err := decoder.Decode(&rawMsg); err != nil {
			if err == io.EOF {
				fmt.Printf("[NasMsg] 连接正常关闭 (EOF): %s, 共收到 %d 条消息\n", remotePeer, msgCount)
			} else {
				fmt.Printf("[NasMsg] JSON 解析错误: %v (已收到 %d 条消息)\n", err, msgCount)
			}
			return
		}

		msgCount++
		msg := string(rawMsg)
		fmt.Printf("[NasMsg] 收到第 %d 条消息 (长度=%d): %s\n", msgCount, len(msg), msg)

		// 回调到 Kotlin 层
		n.mu.RLock()
		handler := n.msgHandler
		n.mu.RUnlock()

		if handler != nil {
			fmt.Printf("[NasMsg] 正在回调到 Kotlin 层...\n")
			handler.OnMessage(ProtocolNasMsg, msg)
			fmt.Printf("[NasMsg] Kotlin 回调完成\n")
		} else {
			fmt.Println("[NasMsg] 警告: 消息回调处理器未设置，消息将被丢弃")
		}
	}
}

func init() {
	// 开启打洞和 AutoNAT 的详细日志
	log.SetLogLevel("p2p-holepunch", "debug")
	log.SetLogLevel("p2p-circuit", "debug")
	log.SetLogLevel("autonat", "debug")
	log.SetLogLevel("net/identify", "debug")
	log.SetLogLevel("p2p/protocol/identify", "debug")
	log.SetLogLevel("identify", "debug")
	log.SetLogLevel("observedaddrs", "debug")
}

// findAvailablePort 随机选择一个可用端口
// network: "tcp" 或 "udp"
// 返回一个在 30000-59999 范围内的可用端口
func findAvailablePort(network string) int {
	const minPort = 30000
	const maxPort = 59999
	const maxAttempts = 100

	for i := 0; i < maxAttempts; i++ {
		port := minPort + mrand.Intn(maxPort-minPort+1)
		if isPortAvailable(network, port) {
			return port
		}
	}
	// 如果随机选择失败，让系统分配（返回 0 会让系统选择）
	// 但这可能导致内网 IP 监听失败，所以尽量避免
	fmt.Printf("[findAvailablePort] 警告: 无法找到可用的 %s 端口，使用默认端口\n", network)
	if network == "tcp" {
		return 39911
	}
	return 40632
}

// isPortAvailable 检测端口是否可用
func isPortAvailable(network string, port int) bool {
	addr := fmt.Sprintf(":%d", port)
	if network == "tcp" {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return false
		}
		ln.Close()
		return true
	}
	// UDP
	conn, err := net.ListenPacket("udp", addr)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// findAvailablePortDual 找一个 TCP 和 UDP 都可用的端口
func findAvailablePortDual() int {
	const minPort = 30000
	const maxPort = 59999
	const maxAttempts = 100

	for i := 0; i < maxAttempts; i++ {
		port := minPort + mrand.Intn(maxPort-minPort+1)
		if isPortAvailable("tcp", port) && isPortAvailable("udp", port) {
			return port
		}
	}
	fmt.Printf("[findAvailablePortDual] 警告: 无法找到 TCP+UDP 都可用的端口，回退到分别查找\n")
	return findAvailablePort("tcp")
}

func shouldReplaceLocalListenerAddr(addr multiaddr.Multiaddr, tcpPort int, udpPort int) bool {
	if addr == nil {
		return false
	}
	if strings.Contains(addr.String(), "p2p-circuit") {
		return false
	}

	ipStr, err := addr.ValueForProtocol(multiaddr.P_IP4)
	if err != nil {
		return false
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	ip4 := ip.To4()
	if ip4 == nil {
		return false
	}

	isWildcard := ip4.Equal(net.IPv4zero)
	isPrivate := ip4.IsPrivate()
	if !isWildcard && !isPrivate {
		return false
	}

	if portStr, err := addr.ValueForProtocol(multiaddr.P_TCP); err == nil {
		port, convErr := strconv.Atoi(portStr)
		return convErr == nil && port == tcpPort
	}

	if portStr, err := addr.ValueForProtocol(multiaddr.P_UDP); err == nil &&
		strings.Contains(addr.String(), "/quic-v1") {
		port, convErr := strconv.Atoi(portStr)
		return convErr == nil && port == udpPort
	}

	return false
}

func parseIPv4String(raw string) string {
	ip := net.ParseIP(strings.TrimSpace(raw))
	if ip == nil {
		return ""
	}
	ip4 := ip.To4()
	if ip4 == nil {
		return ""
	}
	return ip4.String()
}

func buildWildcardListenerAddrs(tcpPort int, udpPort int) []multiaddr.Multiaddr {
	addrs := make([]multiaddr.Multiaddr, 0, 2)
	if tcpPort > 0 {
		if addr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", tcpPort)); err == nil {
			addrs = append(addrs, addr)
		}
	}
	if udpPort > 0 {
		if addr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/0.0.0.0/udp/%d/quic-v1", udpPort)); err == nil {
			addrs = append(addrs, addr)
		}
	}
	return multiaddr.Unique(addrs)
}

func filterConcreteLANListenerAddrs(addrs []multiaddr.Multiaddr, tcpPort int, udpPort int) []multiaddr.Multiaddr {
	if len(addrs) == 0 {
		return nil
	}
	result := make([]multiaddr.Multiaddr, 0, len(addrs))
	for _, addr := range addrs {
		if shouldReplaceLocalListenerAddr(addr, tcpPort, udpPort) {
			result = append(result, addr)
		}
	}
	return multiaddr.Unique(result)
}

func isQUICListenerAddr(addr multiaddr.Multiaddr) bool {
	if addr == nil {
		return false
	}
	if !strings.Contains(addr.String(), "/quic-v1") {
		return false
	}
	_, err := addr.ValueForProtocol(multiaddr.P_UDP)
	return err == nil
}

func splitListenerAddrsByTransport(addrs []multiaddr.Multiaddr) (tcpAddrs []multiaddr.Multiaddr, quicAddrs []multiaddr.Multiaddr) {
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		if isQUICListenerAddr(addr) {
			quicAddrs = append(quicAddrs, addr)
			continue
		}
		if _, err := addr.ValueForProtocol(multiaddr.P_TCP); err == nil {
			tcpAddrs = append(tcpAddrs, addr)
		}
	}
	return multiaddr.Unique(tcpAddrs), multiaddr.Unique(quicAddrs)
}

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

type listenerTransportState struct {
	TCPPorts  []int
	QUICPorts []int
}

func (s listenerTransportState) HasTCP() bool {
	return len(s.TCPPorts) > 0
}

func (s listenerTransportState) HasQUIC() bool {
	return len(s.QUICPorts) > 0
}

func (s listenerTransportState) DebugString() string {
	return fmt.Sprintf("tcp=%v quic=%v", s.TCPPorts, s.QUICPorts)
}

func getListenerTransportState(inputAddrs []multiaddr.Multiaddr, h host.Host, fallbackTCP int, fallbackUDP int) listenerTransportState {
	tcpPorts := make(map[int]struct{})
	quicPorts := make(map[int]struct{})

	collect := func(addrs []multiaddr.Multiaddr) {
		for _, addr := range addrs {
			if addr == nil || strings.Contains(addr.String(), "p2p-circuit") {
				continue
			}
			if portStr, err := addr.ValueForProtocol(multiaddr.P_TCP); err == nil {
				if port, convErr := strconv.Atoi(portStr); convErr == nil && port > 0 {
					tcpPorts[port] = struct{}{}
				}
			}
			if portStr, err := addr.ValueForProtocol(multiaddr.P_UDP); err == nil &&
				strings.Contains(addr.String(), "/quic-v1") {
				if port, convErr := strconv.Atoi(portStr); convErr == nil && port > 0 {
					quicPorts[port] = struct{}{}
				}
			}
		}
	}

	collect(inputAddrs)
	if h != nil && h.Network() != nil {
		collect(h.Network().ListenAddresses())
	}

	if len(tcpPorts) == 0 && fallbackTCP > 0 && h == nil {
		tcpPorts[fallbackTCP] = struct{}{}
	}
	if len(quicPorts) == 0 && fallbackUDP > 0 && h == nil {
		quicPorts[fallbackUDP] = struct{}{}
	}

	return listenerTransportState{
		TCPPorts:  sortedPortKeys(tcpPorts),
		QUICPorts: sortedPortKeys(quicPorts),
	}
}

func sortedPortKeys(values map[int]struct{}) []int {
	if len(values) == 0 {
		return nil
	}
	result := make([]int, 0, len(values))
	for port := range values {
		result = append(result, port)
	}
	sort.Ints(result)
	return result
}

func filterLocalAdvertisedListenerAddrs(addrs []multiaddr.Multiaddr, tcpPort int, udpPort int) []string {
	if len(addrs) == 0 {
		return nil
	}
	result := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if shouldReplaceLocalListenerAddr(addr, tcpPort, udpPort) {
			result = append(result, addr.String())
		}
	}
	sort.Strings(result)
	return result
}

func diffStringSets(current []string, previous []string) (added []string, removed []string) {
	currentSet := make(map[string]struct{}, len(current))
	previousSet := make(map[string]struct{}, len(previous))

	for _, item := range current {
		currentSet[item] = struct{}{}
	}
	for _, item := range previous {
		previousSet[item] = struct{}{}
	}

	for _, item := range current {
		if _, ok := previousSet[item]; !ok {
			added = append(added, item)
		}
	}
	for _, item := range previous {
		if _, ok := currentSet[item]; !ok {
			removed = append(removed, item)
		}
	}

	sort.Strings(added)
	sort.Strings(removed)
	return added, removed
}

// containsAddr 检查地址列表中是否已包含指定地址
func containsAddr(addrs []multiaddr.Multiaddr, target multiaddr.Multiaddr) bool {
	targetStr := target.String()
	for _, addr := range addrs {
		if addr.String() == targetStr {
			return true
		}
	}
	return false
}
