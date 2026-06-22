package nasapp

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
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
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/wlynxg/anet"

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
const peerDisconnectTimeout = 5 * time.Second
const peerDisconnectPollInterval = 100 * time.Millisecond
const quicListenerRestoreAttempts = 2
const quicListenerRestoreRetryDelay = 300 * time.Millisecond
const holePunchRelayDrainDelay = 1500 * time.Millisecond

// ============================================================================
// 公网地址探测结果（全局变量）
// ============================================================================

var (
	// 当前网络环境下可广播的单个 LAN IPv4 地址（由 anet 维护）
	currentLANIP string

	// 保护锁
	publicAddrMu sync.RWMutex

	enableAddrsFactoryLog = false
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
	if peerID == "" {
		return
	}
	if n == nil || n.h == nil {
		fmt.Printf("[clearPeerBackoff] host unavailable, skip peer=%s\n", peerID)
		return
	}
	netw := n.h.Network()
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
	if peerID == "" || n == nil || n.h == nil {
		return true
	}
	netw := n.h.Network()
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

// MessageHandler 消息回调接口（供 Kotlin 实现）
type MessageHandler interface {
	OnMessage(protocol string, message string)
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

	// 消息回调处理器
	msgHandler MessageHandler

	// 代理实际绑定的端口（可能与请求端口不同，当首选端口被占用时）
	proxyActualPort int

	// 当前监听的端口（用于动态添加监听地址）
	tcpPort int
	udpPort int

	// Go 侧连接事务流水号，用于串联一次 doConnect 的底层日志
	connectSequence uint64

	// 直连路径诊断状态。
	// 用于区分当前公网直连是由 DCUtR 打洞建立，还是直接公网拨号建立。
	lastHolePunchPeerID    string
	lastHolePunchSuccess   bool
	lastHolePunchAtUnix    int64
	lastDirectDialPeerID   string
	lastDirectDialSuccess  bool
	lastDirectDialAtUnix   int64
	activeDirectPathPeerID string
	activeDirectPathSource string
	activeDirectPathRemote string
	lastPathEventTargetID  string
	lastPathEventPrimary   string
	lastPathEventRemote    string
	lastPathEventStatus    string
	lastPathEventIssue     string
	lastPathEventDetail    string
	lastPathEventTrigger   string
	lastPathEventAtUnix    int64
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

type mobileHolePunchTracer struct {
	node *MobileNode
}

func (t *mobileHolePunchTracer) Trace(evt *holepunch.Event) {
	if t == nil || t.node == nil || evt == nil {
		return
	}

	t.node.mu.Lock()
	defer t.node.mu.Unlock()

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
		directPathLogf(
			"holepunch_start remotePeer=%s candidateAddrs=%v rtt=%s peerstore=%s",
			remotePeerID,
			startEvt.RemoteAddrs,
			startEvt.RTT,
			formatMultiaddrs(t.node.h.Peerstore().Addrs(evt.Remote)),
		)
	case holepunch.EndHolePunchEvtT:
		hpEvt, ok := evt.Evt.(*holepunch.EndHolePunchEvt)
		if !ok {
			return
		}
		t.node.lastHolePunchPeerID = remotePeerID
		t.node.lastHolePunchSuccess = hpEvt.Success
		t.node.lastHolePunchAtUnix = evt.Timestamp
		if hpEvt.Success {
			t.node.emitTransportStateAsync("", "connected", "none", "", "holepunch_success")
			t.node.scheduleRelayPathConvergence(evt.Remote, "holepunch_success")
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
			"direct_dial remotePeer=%s success=%t err=%s peerstore=%s",
			remotePeerID,
			directEvt.Success,
			directEvt.Error,
			formatMultiaddrs(t.node.h.Peerstore().Addrs(evt.Remote)),
		)
		if directEvt.Success {
			t.node.emitTransportStateAsync("", "connected", "none", "", "direct_dial_success")
			t.node.scheduleRelayPathConvergence(evt.Remote, "direct_dial_success")
		}
	case holepunch.ProtocolErrorEvtT:
		protocolEvt, ok := evt.Evt.(*holepunch.ProtocolErrorEvt)
		if !ok {
			return
		}
		// 这类协议错误先不输出 Go 侧包装日志，避免和 libp2p 原生日志重复。
		_ = protocolEvt
	}
}

type PathEvent struct {
	Type                string `json:"type"`
	TargetPeerID        string `json:"targetPeerId"`
	NetworkStatus       string `json:"networkStatus"`
	Connected           bool   `json:"connected"`
	PrimaryPath         string `json:"primaryPath"`
	PathTruth           string `json:"pathTruth"`
	ActivePath          string `json:"activePath"`
	RemoteAddr          string `json:"remoteAddr"`
	AvailablePathMask   int    `json:"availablePathMask"`
	RelayConnectedness  string `json:"relayConnectedness"`
	TargetConnectedness string `json:"targetConnectedness"`
	Issue               string `json:"connectionIssue"`
	IssueDetail         string `json:"connectionIssueDetail"`
	Source              string `json:"source"`
	Trigger             string `json:"trigger"`
	EventAtUnix         int64  `json:"eventAtUnix"`
}

func pathTruthFromPrimaryPath(primary string) string {
	switch primary {
	case "direct_lan":
		return "directLan"
	case "direct_holepunch":
		return "directHolepunch"
	case "direct_public":
		return "directPublic"
	case "relay":
		return "relay"
	default:
		return "none"
	}
}

func activePathFromPrimaryPath(primary string) string {
	switch primary {
	case "direct_lan":
		return "lan"
	case "direct_holepunch":
		return "holepunch"
	case "direct_public":
		return "publicDirect"
	case "relay":
		return "relay"
	default:
		return "none"
	}
}

func classifyTransportIssue(err error) (issue string, detail string) {
	if err == nil {
		return "none", ""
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

func (n *MobileNode) shouldObservePathForPeer(peerID peer.ID) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if peerID == "" {
		return false
	}
	return peerID == n.targetPeer.ID || peerID == n.relayPeer.ID
}

func (n *MobileNode) emitTransportStateAsync(targetPeerID string, networkStatus string, issue string, issueDetail string, trigger string) {
	if n == nil {
		return
	}

	go func() {
		n.mu.Lock()
		n.lastPathEventTargetID = strings.TrimSpace(targetPeerID)
		n.lastPathEventStatus = networkStatus
		n.lastPathEventIssue = issue
		n.lastPathEventDetail = issueDetail
		n.lastPathEventTrigger = trigger
		n.lastPathEventAtUnix = time.Now().UnixMilli()
		handler := n.msgHandler
		if handler == nil {
			n.mu.Unlock()
			return
		}
		info := n.getConnectionInfoLocked()
		if info != nil {
			n.lastPathEventPrimary = info.PrimaryPath
			n.lastPathEventRemote = info.RemoteAddr
		}
		n.mu.Unlock()

		if info == nil {
			return
		}

		resolvedTargetID := strings.TrimSpace(targetPeerID)
		if resolvedTargetID == "" {
			resolvedTargetID = info.TargetPeerID
		}

		primaryPath := info.PrimaryPath
		if primaryPath == "" || primaryPath == "disconnected" {
			primaryPath = "disconnected"
		}

		event := PathEvent{
			Type:                "transport_state",
			TargetPeerID:        resolvedTargetID,
			NetworkStatus:       networkStatus,
			Connected:           networkStatus == "connected",
			PrimaryPath:         primaryPath,
			PathTruth:           pathTruthFromPrimaryPath(primaryPath),
			ActivePath:          activePathFromPrimaryPath(primaryPath),
			RemoteAddr:          info.RemoteAddr,
			AvailablePathMask:   info.AvailablePathMask,
			RelayConnectedness:  info.RelayConnectedness,
			TargetConnectedness: info.TargetConnectedness,
			Issue:               issue,
			IssueDetail:         issueDetail,
			Source:              info.DirectPathSource,
			Trigger:             trigger,
			EventAtUnix:         time.Now().UnixMilli(),
		}
		if event.Source == "" {
			event.Source = "unknown"
		}

		payload, err := json.Marshal(event)
		if err != nil {
			directPathLogf("emit transport state failed marshal trigger=%s err=%v", trigger, err)
			return
		}
		directPathLogf(
			"emit transport state status=%s trigger=%s target=%s path=%s issue=%s detail=%s",
			event.NetworkStatus,
			event.Trigger,
			event.TargetPeerID,
			event.PrimaryPath,
			event.Issue,
			event.IssueDetail,
		)
		handler.OnMessage(ProtocolPathEvent, string(payload))
	}()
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
	PeerID       string // 节点 PeerID
	PrivKeyBytes []byte // 私钥字节（仅当 Go 端生成时有值，Flutter 需要保存）
	IsNewKey     bool   // 是否是新生成的私钥
	P2pPort      int    // 节点监听端口（TCP 和 UDP/QUIC 统一使用同一端口）
}

// NewMobileNode 会创建一个新的节点实例.
func NewMobileNode() *MobileNode {
	// 开启 libp2p 详细日志
	// 建议只开启关键模块，否则日志太多会刷屏
	os.Setenv("GOLOG_LOG_LEVEL", "relay=debug,swarm2=debug,basichost=debug,net/identify=debug,p2p/protocol/identify=debug,p2p/protocol/holepunch=debug,autonat=debug")

	ctx, cancel := context.WithCancel(context.Background())
	return &MobileNode{
		ctx:    ctx,
		cancel: cancel,
	}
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

	n.mu.Lock()
	defer n.mu.Unlock()

	var _ = holepunch.Protocol // 这一行必须和 NewHost 在同一个 .go 文件
	var _ = autonatv2.ServiceName

	// 0. 重置Context (Fix: 必须重新生成，否则重启后 context 依然是 Canceled 状态)
	if n.cancel != nil {
		n.cancel() // 确保旧的被取消
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())

	// 如果节点已存在，先关闭旧节点
	if n.h != nil {
		fmt.Println("节点已存在，正在关闭旧节点...")
		n.h.Close()
		n.h = nil
		// 重置目标节点信息
		n.clearDirectPathTraceLocked()
		n.targetPeer = peer.AddrInfo{}
	}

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

	// 使用 anet 获取当前本地 IP（Android 专用）
	localIP := getCurrentLANIPFromAnet()
	setCurrentLANIP(localIP)
	fmt.Printf("[StartHost] anet 当前内网 IP: %s\n", localIP)

	// 随机选择可用端口（TCP 和 UDP 统一使用同一端口）
	p2pPort := findAvailablePortDual()
	tcpPort := p2pPort
	udpPort := p2pPort
	fmt.Printf("[StartHost] 选择统一端口: %d (TCP+UDP)\n", p2pPort)

	// 保存端口到结构体（用于动态添加监听地址）
	n.tcpPort = tcpPort
	n.udpPort = udpPort

	// 构建监听地址列表：0.0.0.0 + 内网 IP
	listenAddrs := []string{
		fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", tcpPort),
		fmt.Sprintf("/ip4/0.0.0.0/udp/%d/quic-v1", udpPort),
	}
	// 追加内网 IP 的监听地址
	if localIP != "" {
		listenAddrs = append(listenAddrs,
			fmt.Sprintf("/ip4/%s/tcp/%d", localIP, tcpPort),
			fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", localIP, udpPort),
		)
	}
	fmt.Printf("[StartHost] 监听地址: %v\n", listenAddrs)

	opts := []libp2p.Option{
		libp2p.Identity(privKey),
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.EnableAutoRelayWithStaticRelays([]peer.AddrInfo{relayAddrInfo}),
		libp2p.EnableHolePunching(
			holepunch.WithTracer(&mobileHolePunchTracer{node: n}),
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
			listenerState := getListenerTransportState(addrs, n.h, tcpPort, udpPort)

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

	// 创建libp2p主机
	h, err := libp2p.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("创建主机失败: %v", err)
	}
	n.h = h

	fmt.Printf("App Host 启动成功. 节点ID: %s\n", n.h.ID().String())
	for _, addr := range n.h.Addrs() {
		fmt.Printf("节点监听地址: %s\n", addr.String())
	}

	n.registerNetworkDiagnostics()
	n.registerEventBusDiagnostics()

	fmt.Printf("=== 协议检查开始 ===\n")
	protocols := n.h.Mux().Protocols()
	fmt.Printf("libp2p支持的协议总数: %d\n", len(protocols))

	for i, p := range protocols {
		protocolStr := string(p)
		fmt.Printf("[%d] %s\n", i+1, protocolStr)

		if protocolStr == "/libp2p/dcutr" {
			logger.Info("*** 找到DCUtR协议 ***")
		}
	}

	// 注册 StreamHandler（接收 NAS 主动推送的消息）
	n.registerStreamHandlers()

	return &StartHostResult{
		PeerID:       n.h.ID().String(),
		PrivKeyBytes: newPrivKeyBytes,
		IsNewKey:     isNewKey,
		P2pPort:      p2pPort,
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

func (n *MobileNode) refreshListenAddrsOnlyLocked(trace string, beforeLANIP string, localIP string) error {
	beforeAdvertised := n.h.Addrs()
	beforeLocalAdvertised := filterLocalAdvertisedListenerAddrs(beforeAdvertised, n.tcpPort, n.udpPort)

	fmt.Printf("[RefreshListenAddrs] anet 当前内网 IP: %s\n", localIP)
	fmt.Printf("[RefreshListenAddrs] 旧 LAN IP: %s\n", beforeLANIP)
	fmt.Printf("[RefreshListenAddrs] 新 LAN IP: %s\n", getCurrentLANIP())

	currentAddrs := n.h.Network().ListenAddresses()
	fmt.Printf("[RefreshListenAddrs] 当前监听地址: %v\n", currentAddrs)
	fmt.Printf(
		"[RefreshListenAddrs] 准备同步真实监听集合与地址广播；当前监听地址数量: %d\n",
		len(currentAddrs),
	)
	for i, addr := range currentAddrs {
		fmt.Printf("[RefreshListenAddrs] 监听[%d]: %s\n", i, addr.String())
	}
	listenerState := getListenerTransportState(currentAddrs, n.h, n.tcpPort, n.udpPort)
	fmt.Printf("[RefreshListenAddrs] 当前监听快照: %s\n", listenerState.DebugString())
	n.logLocalAddrDiagnosticsLocked(trace, "before_listener_soft_reset")

	if err := n.refreshConcreteLANListenersLocked(trace, beforeLANIP, localIP); err != nil {
		fmt.Printf("[RefreshListenAddrs] listener soft reset 失败: %v\n", err)
	}
	n.logLocalAddrDiagnosticsLocked(trace, "after_listener_soft_reset")

	afterAdvertised := n.h.Addrs()
	afterLocalAdvertised := filterLocalAdvertisedListenerAddrs(afterAdvertised, n.tcpPort, n.udpPort)
	addedLocal, removedLocal := diffStringSets(afterLocalAdvertised, beforeLocalAdvertised)
	fmt.Printf("[RefreshListenAddrs] 刷新前本地广播地址: %v\n", beforeLocalAdvertised)
	fmt.Printf("[RefreshListenAddrs] 刷新后本地广播地址: %v\n", afterLocalAdvertised)
	fmt.Printf("[RefreshListenAddrs] 新增的本地广播地址: %v\n", addedLocal)
	fmt.Printf("[RefreshListenAddrs] 被清理的旧本地广播地址: %v\n", removedLocal)
	fmt.Printf("[RefreshListenAddrs] 刷新后完整广播地址: %s\n", formatMultiaddrs(afterAdvertised))
	n.logLocalAddrDiagnosticsLocked(trace, "after_refresh_complete")
	return nil
}

func (n *MobileNode) resetConnectionsForNetworkChangeLocked(trace string) {
	if n.targetPeer.ID != "" {
		fmt.Printf("[RefreshListenAddrs] 清理目标旧状态: peer=%s peerstore=%s\n",
			n.targetPeer.ID,
			formatMultiaddrs(n.h.Peerstore().Addrs(n.targetPeer.ID)),
		)
		n.forceDisconnectPeer(n.targetPeer.ID, trace)
		n.waitForPeerDisconnected(n.targetPeer.ID, trace, peerDisconnectTimeout)
		n.clearPeerBackoff(n.targetPeer.ID)
		n.clearDirectPathTraceForPeerLocked(n.targetPeer.ID)
	}
	if n.relayPeer.ID != "" {
		fmt.Printf("[RefreshListenAddrs] 清理中继旧状态: peer=%s peerstore=%s\n",
			n.relayPeer.ID,
			formatMultiaddrs(n.h.Peerstore().Addrs(n.relayPeer.ID)),
		)
		n.forceDisconnectPeer(n.relayPeer.ID, trace)
		n.waitForPeerDisconnected(n.relayPeer.ID, trace, peerDisconnectTimeout)
		n.clearPeerBackoff(n.relayPeer.ID)
	}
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
	// 检查与目标节点的连接状态
	// 中继连接可能是 Limited 状态，也算连接成功
	connectedness := n.h.Network().Connectedness(n.targetPeer.ID)
	return connectedness == network.Connected || connectedness == network.Limited
}

// RefreshListenAddrs 刷新监听地址（网络变化时调用）
// 获取当前内网 IP，动态添加新的监听地址
// 用于 WiFi 断开重连后重新监听新的内网 IP
func (n *MobileNode) RefreshListenAddrs() (err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("RefreshListenAddrs", r)
			err = fmt.Errorf("RefreshListenAddrs panic: %v", r)
		}
	}()
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.h == nil {
		return fmt.Errorf("节点未启动")
	}

	if n.tcpPort == 0 || n.udpPort == 0 {
		return fmt.Errorf("端口未初始化")
	}

	beforeLANIP := getCurrentLANIP()
	localIP := getCurrentLANIPFromAnet()
	setCurrentLANIP(localIP)
	if err := n.refreshListenAddrsOnlyLocked("refresh_listen_addrs", beforeLANIP, localIP); err != nil {
		return err
	}
	n.resetConnectionsForNetworkChangeLocked("refresh_listen_addrs")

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

func (n *MobileNode) registerNetworkDiagnostics() {
	if n == nil || n.h == nil || n.h.Network() == nil {
		return
	}

	n.h.Network().Notify(&network.NotifyBundle{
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

func (n *MobileNode) registerEventBusDiagnostics() {
	if n == nil || n.h == nil {
		return
	}

	bus := n.h.EventBus()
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
			case <-n.ctx.Done():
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

func (n *MobileNode) logLocalAddrDiagnosticsLocked(trace string, stage string) {
	if n == nil || n.h == nil || n.h.Network() == nil {
		logConnectTrace(trace, "local addr diag[%s]: host unavailable", stage)
		return
	}

	hostAddrs := multiaddr.Unique(n.h.Addrs())
	listenAddrs := multiaddr.Unique(n.h.Network().ListenAddresses())
	listenerState := getListenerTransportState(nil, n.h, n.tcpPort, n.udpPort)

	allAddrs := []multiaddr.Multiaddr(nil)
	reachable := []multiaddr.Multiaddr(nil)
	unreachable := []multiaddr.Multiaddr(nil)
	unknown := []multiaddr.Multiaddr(nil)
	if bh, ok := n.h.(*basichost.BasicHost); ok {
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

	// 获取连接状态
	connectedness := n.h.Network().Connectedness(n.targetPeer.ID)
	info.Connectedness = connectednessToString(connectedness)
	if connectedness != network.Connected && connectedness != network.Limited {
		info.DebugSummary = n.connectionDebugSummaryLocked()
		return info
	}

	// 获取与目标节点的所有连接
	conns := n.h.Network().ConnsToPeer(n.targetPeer.ID)
	info.TargetConnCount = len(conns)
	if len(conns) == 0 {
		info.DebugSummary = n.connectionDebugSummaryLocked()
		return info
	}

	// 分析连接类型（优先级：内网直连 > 公网直连 > 中继）
	// 可能同时存在多个连接（如中继 + 直连），需要找到最优的
	var relayAddr, lanAddr, directAddr string

	for _, conn := range conns {
		remoteMA := conn.RemoteMultiaddr()
		remoteAddr := remoteMA.String()

		// 1. 中继连接（优先级最低）
		if strings.Contains(remoteAddr, "p2p-circuit") {
			if relayAddr == "" {
				relayAddr = remoteAddr
			}
			continue
		}

		// 2. 内网直连（优先级最高）
		if ip, err := manet.ToIP(remoteMA); err == nil && ip.IsPrivate() {
			lanAddr = remoteAddr
			break // 内网直连是最优的，直接退出
		}

		// 3. 公网直连（打洞成功，优先级次高）
		if directAddr == "" {
			directAddr = remoteAddr
		}
	}

	// 根据优先级设置最终类型
	switch {
	case lanAddr != "":
		info.Type = "direct_lan"
		info.RemoteAddr = lanAddr
		info.IsLan = true
	case directAddr != "":
		info.DirectPathSource = n.resolveDirectPathSourceLocked(n.targetPeer.ID)
		if info.DirectPathSource == "unknown" &&
			n.activeDirectPathPeerID == info.TargetPeerID &&
			n.activeDirectPathRemote == directAddr &&
			(n.activeDirectPathSource == "holepunch" || n.activeDirectPathSource == "direct_dial") {
			info.DirectPathSource = n.activeDirectPathSource
		}
		// ForceReachabilityPrivate 模式下，所有公网直连通道都是 DCUtR 打洞建立的，
		// 即使 DirectPathSource 为 "unknown"（追踪数据因重连被清除），也应标记为打洞直连。
		if info.DirectPathSource == "holepunch" || info.DirectPathSource == "unknown" {
			info.Type = "direct_holepunch"
		} else {
			info.Type = "direct_public"
		}
		info.RemoteAddr = directAddr
		n.rememberDirectPathSourceLocked(n.targetPeer.ID, directAddr, info.DirectPathSource)
	case relayAddr != "":
		info.Type = "relay"
		info.RemoteAddr = relayAddr
		info.IsRelay = true
	}

	info.PrimaryPath = info.Type
	if lanAddr != "" {
		info.AvailablePathMask |= 1
	}
	if directAddr != "" {
		info.AvailablePathMask |= 2
	}
	if relayAddr != "" {
		info.AvailablePathMask |= 4
	}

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
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.proxySrv != nil {
		fmt.Println("Proxy already started")
		return n.proxyActualPort, nil
	}

	// 尝试绑定端口，如果被占用则递增尝试
	var listener net.Listener
	boundPort := 0
	for i := 0; i < proxyPortFallbackAttempts; i++ {
		candidatePort := proxyPort + i
		addr := fmt.Sprintf("127.0.0.1:%d", candidatePort)
		listener, err = net.Listen("tcp", addr)
		if err == nil {
			boundPort = candidatePort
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

	n.proxyActualPort = boundPort

	// 构造本地 HTTP 代理服务器，配置合理的超时以提升健壮性
	n.proxySrv = &http.Server{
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

	fmt.Printf("[Proxy] 启动成功，监听端口: %d\n", boundPort)

	go func() {
		if err := n.proxySrv.Serve(listener); err != nil && err != http.ErrServerClosed {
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
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.proxySrv == nil {
		return nil
	}
	fmt.Println("关闭 HTTP 代理服务器...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := n.proxySrv.Shutdown(shutdownCtx); err != nil {
		fmt.Printf("优雅关闭代理超时，强制关闭: %v\n", err)
		n.proxySrv.Close()
	}
	n.proxySrv = nil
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
	defer stream.Close()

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

	// 读取响应阶段
	stream.SetReadDeadline(time.Now().Add(300 * time.Second))

	// fmt.Printf("stream流程 3开始读取响应 rid=%d...\n", rid)
	respStart := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(stream), r)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to read response: %v", err), http.StatusBadGateway)
		return
	}
	respHeaderDone := time.Now()
	// fmt.Printf("stream流程 4结束读取响应 rid=%d status=%s\n", rid, resp.Status)
	defer resp.Body.Close()

	// 复制响应头
	for k, v := range resp.Header {
		for _, vv := range v {
			w.Header().Add(k, vv)
		}
	}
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

func (n *MobileNode) openStreamWithRecovery(h host.Host, targetPeer peer.AddrInfo, proto string, rid int64, contentLength int64) (network.Stream, error) {
	openStream := func(currHost host.Host, currTarget peer.AddrInfo) (network.Stream, error) {
		timeout := 30 * time.Second
		if contentLength > 10*1024*1024 {
			timeout = 1 * time.Minute
		}
		streamCtx, streamCancel := context.WithTimeout(context.Background(), timeout)
		defer streamCancel()
		return currHost.NewStream(
			network.WithAllowLimitedConn(streamCtx, proto),
			currTarget.ID,
			protocol.ID(proto),
		)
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

	n.mu.RLock()
	newHost := n.h
	newTarget := n.targetPeer
	n.mu.RUnlock()
	if newHost == nil || newTarget.ID == "" {
		return nil, fmt.Errorf("proxy recovery finished but target is unavailable")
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
	if n.h == nil {
		n.mu.RUnlock()
		return fmt.Errorf("node not started")
	}
	if n.targetPeer.ID == "" {
		n.mu.RUnlock()
		return fmt.Errorf("target peer not set")
	}
	relayAddr := ""
	if n.relayPeer.ID != "" && len(n.relayPeer.Addrs) > 0 {
		relayAddr = n.relayPeer.Addrs[0].String() + "/p2p/" + n.relayPeer.ID.String()
	}
	n.mu.RUnlock()

	n.logConnectionSnapshot("[Proxy] 自愈重连前快照")
	return n.ReconnectToRelay(relayAddr, targetPeerID)
}

// releaseRelayReservation 释放中继预留
func (n *MobileNode) releaseRelayReservation(trace string) {
	if n.h != nil && n.relayPeer.ID != "" {
		logConnectTrace(trace, "正在释放中继连接...")
		if err := n.h.Network().ClosePeer(n.relayPeer.ID); err != nil {
			logConnectTrace(trace, "断开中继连接时出错: %v", err)
		} else {
			logConnectTrace(trace, "已断开中继连接: %s", n.relayPeer.ID)
		}
	}
	n.relayPeer = peer.AddrInfo{}
}

// DisconnectRelay 断开中继连接并停止自动续订（切换到 LAN 时调用）
// 不会关闭 libp2p 主机，只释放中继资源
func (n *MobileNode) DisconnectRelay() {
	n.mu.Lock()
	defer n.mu.Unlock()

	trace := n.nextConnectTraceLocked()
	logConnectTrace(trace, "断开中继连接（切换到 LAN 模式）...")
	targetPeerID := ""
	if n.targetPeer.ID != "" {
		targetPeerID = n.targetPeer.ID.String()
	}
	n.releaseRelayReservation(trace)
	n.clearDirectPathTraceLocked()
	logConnectTrace(trace, "中继已断开，续订已停止")
	n.emitTransportStateAsync(targetPeerID, "disconnected", "none", "", "disconnect_relay")
}

// Stop stops the node and proxy.
func (n *MobileNode) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()

	fmt.Println("正在停止节点...")

	// 1. 优雅关闭 HTTP 代理服务器
	if n.proxySrv != nil {
		fmt.Println("关闭 HTTP 代理服务器...")
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := n.proxySrv.Shutdown(shutdownCtx); err != nil {
			fmt.Printf("优雅关闭代理超时，强制关闭: %v\n", err)
			n.proxySrv.Close()
		}
		n.proxySrv = nil
	}

	// 2. 释放中继预留（在关闭主机之前）
	n.releaseRelayReservation("stop")

	// 3. 关闭与目标节点的连接
	if n.h != nil && n.targetPeer.ID != "" {
		fmt.Printf("断开与 %s 的连接...\n", n.targetPeer.ID)
		if err := n.h.Network().ClosePeer(n.targetPeer.ID); err != nil {
			fmt.Printf("断开目标节点连接时出错: %v\n", err)
		}
	}

	// 4. 关闭 libp2p 主机
	if n.h != nil {
		fmt.Println("关闭 libp2p 主机...")
		if err := n.h.Close(); err != nil {
			fmt.Printf("关闭主机时出错: %v\n", err)
		}
		n.h = nil
	}

	// 5. 取消 context
	if n.cancel != nil {
		n.cancel()
	}

	// 6. 重置所有状态
	n.clearDirectPathTraceLocked()
	n.targetPeer = peer.AddrInfo{}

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

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.h == nil {
		return nil
	}
	if n.targetPeer.ID == "" {
		return nil
	}

	trace := n.nextConnectTraceLocked()
	targetPeerID := n.targetPeer.ID
	targetPeerIDStr := targetPeerID.String()
	logConnectTrace(trace, "DisconnectTarget: 断开 target=%s", targetPeerID)

	n.forceDisconnectPeer(targetPeerID, trace)
	n.waitForPeerDisconnected(targetPeerID, trace, peerDisconnectTimeout)
	n.clearPeerBackoff(targetPeerID)
	n.clearDirectPathTraceForPeerLocked(targetPeerID)
	n.targetPeer = peer.AddrInfo{}

	logConnectTrace(trace, "DisconnectTarget: 完成 target=%s", targetPeerID)
	n.emitTransportStateAsync(targetPeerIDStr, "disconnected", "none", "", "disconnect_target")
	return nil
}

// forceDisconnectPeer 彻底断开与指定节点的所有连接
// 比 ClosePeer 更可靠：先清地址阻止自动重连，再逐条关闭连接，最后验证
func (n *MobileNode) forceDisconnectPeer(peerID peer.ID, trace string) {
	if n == nil || n.h == nil {
		logConnectTrace(trace, "forceDisconnectPeer: host unavailable, skip peer=%s", peerID)
		return
	}
	netw := n.h.Network()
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

func (n *MobileNode) scheduleRelayPathConvergence(targetPeerID peer.ID, reason string) {
	if n == nil || targetPeerID == "" {
		return
	}

	go func() {
		if n.ctx != nil {
			select {
			case <-time.After(holePunchRelayDrainDelay):
			case <-n.ctx.Done():
				return
			}
		} else {
			time.Sleep(holePunchRelayDrainDelay)
		}
		n.convergeTargetToDirectPath(targetPeerID, reason)
	}()
}

func (n *MobileNode) convergeTargetToDirectPath(targetPeerID peer.ID, reason string) {
	if n == nil || n.h == nil || targetPeerID == "" {
		return
	}

	n.mu.Lock()
	trace := n.nextConnectTraceLocked()
	currentTarget := n.targetPeer.ID
	n.mu.Unlock()

	if currentTarget == "" || currentTarget != targetPeerID {
		logConnectTrace(trace, "relay 收敛跳过: target 已变化 current=%s scheduled=%s reason=%s", currentTarget, targetPeerID, reason)
		return
	}

	netw := n.h.Network()
	if netw == nil {
		logConnectTrace(trace, "relay 收敛跳过: network unavailable target=%s reason=%s", targetPeerID, reason)
		return
	}

	conns := netw.ConnsToPeer(targetPeerID)
	if len(conns) == 0 {
		logConnectTrace(trace, "relay 收敛跳过: 当前无 target 连接 target=%s reason=%s", targetPeerID, reason)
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
		logConnectTrace(trace, "relay 收敛跳过: 尚无直连承载 target=%s reason=%s conns=%s", targetPeerID, reason, formatConnRemotes(conns))
		return
	}
	if len(relayConns) == 0 {
		logConnectTrace(trace, "relay 收敛跳过: 已无 relay 承载 target=%s reason=%s conns=%s", targetPeerID, reason, formatConnRemotes(conns))
		return
	}

	logConnectTrace(trace, "relay 收敛开始: target=%s reason=%s relayConns=%s directConns=%s",
		targetPeerID,
		reason,
		formatConnRemotes(relayConns),
		formatConnRemotes(directConns),
	)
	for _, conn := range relayConns {
		_ = conn.Close()
	}

	time.Sleep(200 * time.Millisecond)

	afterConns := netw.ConnsToPeer(targetPeerID)
	afterRelayConns := make([]network.Conn, 0, len(afterConns))
	afterDirectConns := make([]network.Conn, 0, len(afterConns))
	for _, conn := range afterConns {
		if conn == nil || conn.RemoteMultiaddr() == nil {
			continue
		}
		if strings.Contains(conn.RemoteMultiaddr().String(), "p2p-circuit") {
			afterRelayConns = append(afterRelayConns, conn)
			continue
		}
		afterDirectConns = append(afterDirectConns, conn)
	}

	logConnectTrace(trace, "relay 收敛完成: target=%s reason=%s remainingRelay=%d remainingDirect=%d conns=%s",
		targetPeerID,
		reason,
		len(afterRelayConns),
		len(afterDirectConns),
		formatConnRemotes(afterConns),
	)
}

func (n *MobileNode) connectTargetWithAddrsLocked(trace string, stage string, targetPeerID peer.ID, addrs []multiaddr.Multiaddr, ttl time.Duration, timeout time.Duration) error {
	if n == nil || n.h == nil {
		return fmt.Errorf("节点未启动")
	}
	if targetPeerID == "" {
		return fmt.Errorf("目标节点为空")
	}
	if len(addrs) == 0 {
		return fmt.Errorf("无可用地址")
	}

	targetPeerAddrInfo := peer.AddrInfo{ID: targetPeerID, Addrs: multiaddr.Unique(addrs)}
	n.h.Peerstore().AddAddrs(targetPeerID, targetPeerAddrInfo.Addrs, ttl)
	logConnectTrace(trace, "%s peerstore 地址: %s", stage, formatMultiaddrs(n.h.Peerstore().Addrs(targetPeerID)))

	connectCtx, connectCancel := context.WithTimeout(n.ctx, timeout)
	defer connectCancel()

	if err := n.h.Connect(connectCtx, targetPeerAddrInfo); err != nil {
		return err
	}

	return nil
}

func (n *MobileNode) connectTargetViaRelayLocked(trace string, relayInfo peer.AddrInfo, targetPeerID peer.ID, force bool) error {
	if n == nil || n.h == nil {
		return fmt.Errorf("节点未启动")
	}
	if targetPeerID == "" {
		return fmt.Errorf("目标节点为空")
	}

	relayAddrs, err := buildTargetRelayAddrs(relayInfo, targetPeerID)
	if err != nil {
		logConnectTrace(trace, "构造目标中继地址失败: %v", err)
		return err
	}

	oldPeerstoreAddrs := n.h.Peerstore().Addrs(targetPeerID)
	logConnectTrace(trace, "目标: %s, source=relay 候选地址: %d", targetPeerID, len(relayAddrs))
	logConnectTrace(trace, "目标旧 peerstore 地址: %s", formatMultiaddrs(oldPeerstoreAddrs))

	if n.targetPeer.ID != "" {
		if n.targetPeer.ID != targetPeerID {
			n.clearDirectPathTraceForPeerLocked(n.targetPeer.ID)
		}
		if !force {
			n.forceDisconnectPeer(n.targetPeer.ID, trace)
			n.waitForPeerDisconnected(n.targetPeer.ID, trace, peerDisconnectTimeout)
		}
	}
	n.clearDirectPathTraceForPeerLocked(targetPeerID)
	n.clearPeerBackoff(targetPeerID)

	n.targetPeer = peer.AddrInfo{ID: targetPeerID, Addrs: relayAddrs}

	if err := n.connectTargetWithAddrsLocked(trace, "目标写入后", targetPeerID, relayAddrs, peerstore.PermanentAddrTTL, 10*time.Second); err != nil {
		errStr := err.Error()
		logConnectTrace(trace, "目标预热失败后的 peerstore 地址: %s", formatMultiaddrs(n.h.Peerstore().Addrs(targetPeerID)))
		logConnectTrace(trace, "目标预热失败 class=%s err=%v snapshot=%s", classifyStreamError(err), err, n.connectionDebugSummaryLocked())

		if strings.Contains(errStr, "NO_RESERVATION") {
			logConnectTrace(trace, "NAS 端无预留 (NO_RESERVATION)，不启动后台重获")
			return fmt.Errorf("NAS 节点未在中继注册 (NO_RESERVATION): %v", err)
		}

		if strings.Contains(errStr, "rate limit") {
			logConnectTrace(trace, "中继限流 (rate limit)，不启动后台重获")
			return fmt.Errorf("中继服务器限流 (rate limit): %v", err)
		}

		return fmt.Errorf("目标节点不可达: %v", err)
	}

	logConnectTrace(trace, "目标预热成功后的 peerstore 地址: %s", formatMultiaddrs(n.h.Peerstore().Addrs(targetPeerID)))
	logConnectTrace(trace, "目标预热成功")
	directCandidates := buildDirectDialCandidateAddrs(oldPeerstoreAddrs, n.h.Peerstore().Addrs(targetPeerID))
	if len(directCandidates) == 0 {
		logConnectTrace(trace, "目标直连候选为空（当前仅有 relay 地址）")
	} else {
		logConnectTrace(trace, "目标直连候选: %s", formatMultiaddrs(directCandidates))
		if err := n.connectTargetWithAddrsLocked(trace, "目标主动直连尝试", targetPeerID, directCandidates, peerstore.PermanentAddrTTL, 5*time.Second); err != nil {
			logConnectTrace(trace, "目标主动直连失败 class=%s err=%v", classifyStreamError(err), err)
		} else {
			logConnectTrace(trace, "目标主动直连成功，等待连接收敛")
		}
	}
	n.logLocalAddrDiagnosticsLocked(trace, "target_prewarm_success")
	return nil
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
// - force: 是否强制重建连接（网络切换时必须 true）
//
// 阶梯式验证：每一步成功才进下一步
// ① ClosePeer(中继) → Connect(中继)  → 中继连通了吗？
// ② Reserve(中继)                     → 中继通道可用吗？
// ③ Connect(NAS)                      → NAS 通过中继可达吗？
func (n *MobileNode) doConnect(relayAddr string, nasPeerID string, force bool) (ok bool, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	trace := n.nextConnectTraceLocked()
	initialStatus := "connecting"
	if force {
		initialStatus = "reconnecting"
	}
	n.emitTransportStateAsync(nasPeerID, initialStatus, "none", "", "connect_start")
	defer func() {
		if err != nil {
			issue, detail := classifyTransportIssue(err)
			n.emitTransportStateAsync(nasPeerID, "disconnected", issue, detail, "connect_failed")
			return
		}
		if ok {
			n.emitTransportStateAsync(nasPeerID, "connected", "none", "", "connect_complete")
		}
	}()

	if n.h == nil {
		logConnectTrace(trace, "开始失败: 节点未启动")
		return false, fmt.Errorf("节点未启动，请先调用 StartHost")
	}
	netw := n.h.Network()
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
	logConnectTrace(trace, "开始: force=%v relay=%s nasPeerID=%s snapshot=%s", force, relayInfo.ID, nasPeerID, n.connectionDebugSummaryLocked())
	n.logLocalAddrDiagnosticsLocked(trace, "do_connect_start")

	// ======== 阶段 1：建立中继连接 ========
	logConnectTrace(trace, "阶段1 建立中继连接")

	if force {
		// 硬网络切换后，旧 target / relay 连接、旧 NAT 映射、旧 observed addr
		// 都不再可信。先把 target 和 relay 一起断干净，再开始重建。
		relayState := netw.Connectedness(relayInfo.ID)
		logConnectTrace(trace, "强制模式：先清 target/relay 再重建 (relayConnectedness=%s)",
			connectednessToString(relayState))

		if n.targetPeer.ID != "" {
			logConnectTrace(trace, "强制模式：清理旧 target=%s", n.targetPeer.ID)
			n.forceDisconnectPeer(n.targetPeer.ID, trace)
			n.waitForPeerDisconnected(n.targetPeer.ID, trace, peerDisconnectTimeout)
			n.clearPeerBackoff(n.targetPeer.ID)
			n.clearDirectPathTraceForPeerLocked(n.targetPeer.ID)
		}

		logConnectTrace(trace, "强制模式：清理旧 relay=%s", relayInfo.ID)
		n.forceDisconnectPeer(relayInfo.ID, trace)
		n.waitForPeerDisconnected(relayInfo.ID, trace, peerDisconnectTimeout)
		n.clearPeerBackoff(relayInfo.ID)

		// time.Sleep(relayReconnectCooldown)

		logConnectTrace(trace, "重新连接中继...")
		if err := n.h.Connect(n.ctx, relayInfo); err != nil {
			logConnectTrace(trace, "连接中继失败: %v", err)
			return false, fmt.Errorf("连接中继失败: %v", err)
		}
		logConnectTrace(trace, "中继连接成功")
	} else {
		// 非强制模式：先检查中继是否还活着
		connectedness := netw.Connectedness(relayInfo.ID)
		if connectedness != network.Connected && connectedness != network.Limited {
			// 中继已断开，需要重连
			logConnectTrace(trace, "中继已断开 (connectedness=%s)，重新连接...", connectednessToString(connectedness))
			n.clearPeerBackoff(relayInfo.ID)
			if err := n.h.Connect(n.ctx, relayInfo); err != nil {
				logConnectTrace(trace, "连接中继失败: %v", err)
				return false, fmt.Errorf("连接中继失败: %v", err)
			}
			logConnectTrace(trace, "中继重连成功")
		} else {
			logConnectTrace(trace, "中继状态: %s", connectednessToString(connectedness))
		}
	}

	n.relayPeer = relayInfo

	logConnectTrace(trace, "中继就绪 snapshot=%s", n.connectionDebugSummaryLocked())
	n.logLocalAddrDiagnosticsLocked(trace, "relay_ready")

	// ======== 阶段 3：连接目标 NAS ========
	logConnectTrace(trace, "阶段3 连接目标 NAS")

	if strings.TrimSpace(nasPeerID) == "" {
		n.logLocalAddrDiagnosticsLocked(trace, "do_connect_complete_no_target")
		logConnectTrace(trace, "完成（无目标）snapshot=%s", n.connectionDebugSummaryLocked())
		return true, nil
	}

	targetPeerID, err := peer.Decode(nasPeerID)
	if err != nil {
		logConnectTrace(trace, "解析NAS节点ID失败: %v", err)
		return false, fmt.Errorf("解析NAS节点ID失败: %v", err)
	}

	if err := n.connectTargetViaRelayLocked(trace, relayInfo, targetPeerID, force); err != nil {
		return false, err
	}

	n.logLocalAddrDiagnosticsLocked(trace, "do_connect_complete")
	logConnectTrace(trace, "完成 snapshot=%s", n.connectionDebugSummaryLocked())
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
func (n *MobileNode) registerStreamHandlers() {
	if n.h == nil {
		fmt.Println("[StreamHandler] Host 为空，无法注册 StreamHandler")
		return
	}

	// 注册 NasMsg 协议处理器
	n.h.SetStreamHandler(protocol.ID(ProtocolNasMsg), func(s network.Stream) {
		fmt.Printf("[StreamHandler] 收到入站流，协议: %s, 来自: %s\n", s.Protocol(), s.Conn().RemotePeer())
		go n.handleNasMsg(s)
	})

	fmt.Printf("[StreamHandler] 已注册协议: %s\n", ProtocolNasMsg)

	// 打印当前所有已注册的协议，便于调试
	protocols := n.h.Mux().Protocols()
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

type lanCandidate struct {
	ifaceName string
	ip        string
}

// getCurrentLANIPFromAnet 使用 anet 枚举候选内网 IPv4，并选择当前出网路径对应的那个地址。
func getCurrentLANIPFromAnet() string {
	candidates := getLANIPCandidatesFromAnet()
	if len(candidates) == 0 {
		fmt.Println("anet 当前内网 IP: []")
		return ""
	}
	if len(candidates) == 1 {
		fmt.Printf("anet 当前内网 IP: [%s]\n", candidates[0].ip)
		return candidates[0].ip
	}

	preferred := detectCurrentOutboundIPv4()
	if preferred != "" {
		bestScore := scoreLANCandidate(candidates[0])
		for _, candidate := range candidates {
			if candidate.ip == preferred {
				preferredScore := scoreLANCandidate(candidate)
				if preferredScore >= bestScore {
					fmt.Printf("anet 当前内网 IP: [%s] (route-selected from %v)\n", preferred, formatLANCandidates(candidates))
					return preferred
				}
				fmt.Printf("anet route-selected IPv4 [%s] 降级: iface=%s score=%d, 改用更优候选 [%s] score=%d from %v\n",
					preferred,
					candidate.ifaceName,
					preferredScore,
					candidates[0].ip,
					bestScore,
					formatLANCandidates(candidates),
				)
				break
			}
		}
	}

	selected := candidates[0].ip
	fmt.Printf("anet 当前内网 IP: [%s] (fallback from %v)\n", selected, formatLANCandidates(candidates))
	return selected
}

// getLANIPCandidatesFromAnet 使用 anet 库获取当前所有候选 IPv4（Android 专用）。
func getLANIPCandidatesFromAnet() []lanCandidate {
	var result []lanCandidate
	interfaces, err := anet.Interfaces()
	if err != nil {
		fmt.Printf("anet.Interfaces 失败: %v\n", err)
		return result
	}

	for _, iface := range interfaces {
		// 跳过 loopback 和未启用的接口
		if iface.Flags&net.FlagLoopback != 0 || iface.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, _ := anet.InterfaceAddrsByInterface(&iface)
		for _, addr := range addrs {
			var ip net.IP
			switch v := addr.(type) {
			case *net.IPNet:
				ip = v.IP
			case *net.IPAddr:
				ip = v.IP
			}
			if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
				continue
			}
			if ip4 := ip.To4(); ip4 != nil {
				result = append(result, lanCandidate{
					ifaceName: iface.Name,
					ip:        ip4.String(),
				})
			}
		}
	}
	sort.SliceStable(result, func(i, j int) bool {
		leftScore := scoreLANCandidate(result[i])
		rightScore := scoreLANCandidate(result[j])
		if leftScore != rightScore {
			return leftScore > rightScore
		}
		if result[i].ifaceName != result[j].ifaceName {
			return result[i].ifaceName < result[j].ifaceName
		}
		return result[i].ip < result[j].ip
	})
	fmt.Printf("anet 候选内网 IP: %v\n", formatLANCandidates(result))
	return result
}

func detectCurrentOutboundIPv4() string {
	targets := []string{
		fmt.Sprintf("%s:%d", defaultRelayIP, defaultRelayPort),
		"1.1.1.1:53",
		"8.8.8.8:53",
	}
	for _, target := range targets {
		conn, err := net.Dial("udp4", target)
		if err != nil {
			continue
		}
		localAddr, ok := conn.LocalAddr().(*net.UDPAddr)
		conn.Close()
		if !ok || localAddr == nil || localAddr.IP == nil {
			continue
		}
		ip := parseIPv4String(localAddr.IP.String())
		if ip != "" {
			return ip
		}
	}
	return ""
}

func formatLANCandidates(candidates []lanCandidate) string {
	if len(candidates) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.ip == "" {
			continue
		}
		if strings.TrimSpace(candidate.ifaceName) == "" {
			parts = append(parts, candidate.ip)
			continue
		}
		parts = append(parts, fmt.Sprintf("%s@%s", candidate.ip, candidate.ifaceName))
	}
	if len(parts) == 0 {
		return "[]"
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func scoreLANCandidate(candidate lanCandidate) int {
	score := 0
	ifaceName := strings.ToLower(strings.TrimSpace(candidate.ifaceName))

	switch {
	case hasAnyPrefix(ifaceName, "wlan", "wifi", "eth", "en"):
		score += 60
	case hasAnyPrefix(ifaceName, "rmnet", "ccmni", "pdp", "wwan"):
		score += 45
	}

	switch {
	case hasAnyPrefix(ifaceName, "docker", "veth", "br-", "virbr", "dummy", "ifb", "tun", "tap", "wg"):
		score -= 90
	case strings.Contains(ifaceName, "bridge"),
		strings.Contains(ifaceName, "vpn"),
		strings.Contains(ifaceName, "tailscale"),
		strings.Contains(ifaceName, "clat"):
		score -= 70
	}

	ip := net.ParseIP(candidate.ip)
	if ip4 := ip.To4(); ip4 != nil {
		switch {
		case ip4[0] == 192 && ip4[1] == 168:
			score += 25
		case ip4[0] == 10:
			score += 20
		case ip4[0] == 172 && ip4[1] >= 16 && ip4[1] <= 31:
			score += 5
		}
	}

	return score
}

func hasAnyPrefix(value string, prefixes ...string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(value, prefix) {
			return true
		}
	}
	return false
}

func buildDirectDialCandidateAddrs(groups ...[]multiaddr.Multiaddr) []multiaddr.Multiaddr {
	publicAddrs := make([]multiaddr.Multiaddr, 0)
	privateAddrs := make([]multiaddr.Multiaddr, 0)
	otherAddrs := make([]multiaddr.Multiaddr, 0)

	for _, addrs := range groups {
		for _, addr := range addrs {
			if addr == nil || strings.Contains(addr.String(), "p2p-circuit") {
				continue
			}

			ip, err := manet.ToIP(addr)
			if err == nil {
				if ip4 := ip.To4(); ip4 != nil && ip4.IsPrivate() {
					privateAddrs = append(privateAddrs, addr)
				} else {
					publicAddrs = append(publicAddrs, addr)
				}
				continue
			}

			otherAddrs = append(otherAddrs, addr)
		}
	}

	result := make([]multiaddr.Multiaddr, 0, len(publicAddrs)+len(otherAddrs)+len(privateAddrs))
	result = append(result, publicAddrs...)
	result = append(result, otherAddrs...)
	result = append(result, privateAddrs...)
	return multiaddr.Unique(result)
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

func buildConcreteLANListenerAddrs(localIP string, tcpPort int, udpPort int) []multiaddr.Multiaddr {
	localIP = parseIPv4String(localIP)

	addrs := make([]multiaddr.Multiaddr, 0, 4)
	if tcpPort > 0 {
		if addr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", tcpPort)); err == nil {
			addrs = append(addrs, addr)
		}
		if localIP != "" {
			if addr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/tcp/%d", localIP, tcpPort)); err == nil {
				addrs = append(addrs, addr)
			}
		}
	}
	if udpPort > 0 {
		if addr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/0.0.0.0/udp/%d/quic-v1", udpPort)); err == nil {
			addrs = append(addrs, addr)
		}
		if localIP != "" {
			if addr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", localIP, udpPort)); err == nil {
				addrs = append(addrs, addr)
			}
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

func (n *MobileNode) listenOnAddrsLocked(trace string, stage string, addrs []multiaddr.Multiaddr) {
	if n == nil || n.h == nil || n.h.Network() == nil || len(addrs) == 0 {
		return
	}
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		if err := n.h.Network().Listen(addr); err != nil {
			logConnectTrace(trace, "%s: Listen 失败 addr=%s err=%v", stage, addr, err)
			continue
		}
		logConnectTrace(trace, "%s: Listen 成功 addr=%s", stage, addr)
	}
}

func (n *MobileNode) repairMissingQUICBaselineLocked(trace string, desiredLocal []multiaddr.Multiaddr) {
	if n == nil || n.h == nil || n.h.Network() == nil || len(desiredLocal) == 0 {
		return
	}

	currentState := getListenerTransportState(nil, n.h, n.tcpPort, n.udpPort)
	if currentState.HasQUIC() {
		return
	}

	logConnectTrace(
		trace,
		"listener repair quic baseline: trigger currentState=%s desired=%s listenAddrs=%s",
		currentState.DebugString(),
		formatMultiaddrs(desiredLocal),
		formatMultiaddrs(n.h.Network().ListenAddresses()),
	)

	if sw, ok := n.h.Network().(*swarm.Swarm); ok {
		visibleLocal := filterConcreteLANListenerAddrs(n.h.Network().ListenAddresses(), n.tcpPort, n.udpPort)
		if len(visibleLocal) > 0 {
			logConnectTrace(trace, "listener repair quic baseline: closing visible local listeners=%s", formatMultiaddrs(visibleLocal))
			sw.ListenClose(visibleLocal...)
			time.Sleep(150 * time.Millisecond)
		}
	}

	for attempt := 1; attempt <= quicListenerRestoreAttempts; attempt++ {
		currentState = getListenerTransportState(nil, n.h, n.tcpPort, n.udpPort)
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
		if err := n.h.Network().Listen(desiredLocal...); err != nil {
			logConnectTrace(trace, "listener repair quic baseline: batch Listen 失败 desired=%s err=%v", formatMultiaddrs(desiredLocal), err)
		} else {
			logConnectTrace(trace, "listener repair quic baseline: batch Listen 成功 desired=%s", formatMultiaddrs(desiredLocal))
		}
	}

	logConnectTrace(
		trace,
		"listener repair quic baseline: done state=%s listenAddrs=%s",
		getListenerTransportState(nil, n.h, n.tcpPort, n.udpPort).DebugString(),
		formatMultiaddrs(n.h.Network().ListenAddresses()),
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

func (n *MobileNode) refreshConcreteLANListenersLocked(trace string, oldLANIP string, newLANIP string) error {
	if n == nil || n.h == nil || n.h.Network() == nil {
		return nil
	}

	current := n.h.Network().ListenAddresses()
	currentConcrete := filterConcreteLANListenerAddrs(current, n.tcpPort, n.udpPort)
	desiredConcrete := buildConcreteLANListenerAddrs(newLANIP, n.tcpPort, n.udpPort)
	toAdd, toRemove := diffMultiaddrs(desiredConcrete, currentConcrete)
	beforeState := getListenerTransportState(current, n.h, n.tcpPort, n.udpPort)
	desiredTCP, desiredQUIC := splitListenerAddrsByTransport(desiredConcrete)

	logConnectTrace(trace,
		"listener soft reset: oldLAN=%s newLAN=%s current=%s desired=%s add=%s remove=%s beforeState=%s",
		oldLANIP,
		newLANIP,
		formatMultiaddrs(currentConcrete),
		formatMultiaddrs(desiredConcrete),
		formatMultiaddrs(toAdd),
		formatMultiaddrs(toRemove),
		beforeState.DebugString(),
	)

	if sw, ok := n.h.Network().(*swarm.Swarm); ok {
		if len(toRemove) > 0 {
			sw.ListenClose(toRemove...)
		}
	}

	afterClose := n.h.Network().ListenAddresses()
	afterCloseConcrete := filterConcreteLANListenerAddrs(afterClose, n.tcpPort, n.udpPort)
	currentTCP, currentQUIC := splitListenerAddrsByTransport(afterCloseConcrete)
	missingTCP, _ := diffMultiaddrs(desiredTCP, currentTCP)
	if len(missingTCP) > 0 {
		n.listenOnAddrsLocked(trace, "listener ensure tcp", missingTCP)
	}

	for attempt := 1; attempt <= quicListenerRestoreAttempts; attempt++ {
		currentState := getListenerTransportState(nil, n.h, n.tcpPort, n.udpPort)
		if currentState.HasQUIC() || len(desiredQUIC) == 0 {
			break
		}
		if attempt > 1 {
			time.Sleep(quicListenerRestoreRetryDelay)
		}
		currentLocal := filterConcreteLANListenerAddrs(n.h.Network().ListenAddresses(), n.tcpPort, n.udpPort)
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
		n.listenOnAddrsLocked(trace, "listener ensure quic", missingQUIC)
	}

	afterAddrs := n.h.Network().ListenAddresses()
	afterState := getListenerTransportState(afterAddrs, n.h, n.tcpPort, n.udpPort)
	if !afterState.HasQUIC() && len(desiredQUIC) > 0 {
		logConnectTrace(
			trace,
			"listener soft reset: QUIC 未恢复 desired=%s after=%s afterState=%s",
			formatMultiaddrs(desiredQUIC),
			formatMultiaddrs(afterAddrs),
			afterState.DebugString(),
		)
		n.repairMissingQUICBaselineLocked(trace, desiredConcrete)
		afterAddrs = n.h.Network().ListenAddresses()
		afterState = getListenerTransportState(afterAddrs, n.h, n.tcpPort, n.udpPort)
	}
	logConnectTrace(trace, "listener soft reset: after=%s afterState=%s", formatMultiaddrs(afterAddrs), afterState.DebugString())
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
