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
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/pion/stun"
	"github.com/wlynxg/anet"

	_ "github.com/libp2p/go-libp2p/p2p/host/autonat/pb"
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

// ============================================================================
// 公网地址探测结果（全局变量）
// ============================================================================

var (
	// STUN 探测结果 (IP:Port，最准确，用于 UDP/QUIC)
	stunIP   string
	stunPort int

	// HTTP 探测结果 (只有 IP，兜底)
	httpIP string

	// 保护锁
	publicAddrMu sync.RWMutex

	enableAddrsFactoryLog = false
)

func SetAddrsFactoryLogEnabled(enabled bool) {
	publicAddrMu.Lock()
	enableAddrsFactoryLog = enabled
	publicAddrMu.Unlock()
}

func clearPublicAddrCache() {
	publicAddrMu.Lock()
	stunIP = ""
	stunPort = 0
	httpIP = ""
	publicAddrMu.Unlock()
	fmt.Println("已清空公网地址缓存")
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
	maxTargetAddrCandidates = 6

	// 协议标识符
	ProtocolNasMsg = "/wxb_msg" // 接收 NAS 主动推送的消息（如传输进度）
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

func mergeUniqueMultiaddrs(groups ...[]multiaddr.Multiaddr) []multiaddr.Multiaddr {
	merged := make([]multiaddr.Multiaddr, 0)
	seen := make(map[string]struct{})

	for _, group := range groups {
		for _, addr := range group {
			if addr == nil {
				continue
			}
			key := addr.String()
			if key == "" {
				continue
			}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			merged = append(merged, addr)
		}
	}

	return merged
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
	h           host.Host //主机实例
	dht         *dht.IpfsDHT
	ctx         context.Context
	cancel      context.CancelFunc
	proxySrv    *http.Server        //代理服务器实例
	targetPeer  peer.AddrInfo       //目标节点信息
	relayReserv *client.Reservation // 中继预留引用
	relayPeer   peer.AddrInfo       // 当前连接的中继节点信息
	mu          sync.RWMutex        // 读写锁提升并发性能
	renewCtx    context.Context     // 续订协程的 context
	renewCancel context.CancelFunc  // 续订协程取消函数

	// 消息回调处理器
	msgHandler MessageHandler

	// 当前监听的端口（用于动态添加监听地址）
	tcpPort int
	udpPort int

	// Go 侧连接事务流水号，用于串联一次 doConnect 的底层日志
	connectSequence uint64

	// 直连路径诊断状态。
	// 用于区分当前公网直连是由 DCUtR 打洞建立，还是直接公网拨号建立。
	lastHolePunchPeerID   string
	lastHolePunchSuccess  bool
	lastHolePunchAtUnix   int64
	lastDirectDialPeerID  string
	lastDirectDialSuccess bool
	lastDirectDialAtUnix  int64
}

const directPathTraceTTL = 2 * time.Minute

func (n *MobileNode) clearDirectPathTraceLocked() {
	n.lastHolePunchPeerID = ""
	n.lastHolePunchSuccess = false
	n.lastHolePunchAtUnix = 0
	n.lastDirectDialPeerID = ""
	n.lastDirectDialSuccess = false
	n.lastDirectDialAtUnix = 0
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
	case holepunch.EndHolePunchEvtT:
		hpEvt, ok := evt.Evt.(*holepunch.EndHolePunchEvt)
		if !ok {
			return
		}
		t.node.lastHolePunchPeerID = remotePeerID
		t.node.lastHolePunchSuccess = hpEvt.Success
		t.node.lastHolePunchAtUnix = evt.Timestamp
	case holepunch.DirectDialEvtT:
		directEvt, ok := evt.Evt.(*holepunch.DirectDialEvt)
		if !ok {
			return
		}
		t.node.lastDirectDialPeerID = remotePeerID
		t.node.lastDirectDialSuccess = directEvt.Success
		t.node.lastDirectDialAtUnix = evt.Timestamp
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
	PeerID       string // 节点 PeerID
	PrivKeyBytes []byte // 私钥字节（仅当 Go 端生成时有值，Flutter 需要保存）
	IsNewKey     bool   // 是否是新生成的私钥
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
		if n.dht != nil {
			n.dht.Close()
			n.dht = nil
		}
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

	// 使用 anet 获取本地 IP（Android 专用）
	localIPs := getLocalIPsFromAnet()
	fmt.Printf("[StartHost] anet 发现的内网 IP: %v\n", localIPs)

	// 随机选择可用端口
	tcpPort := findAvailablePort("tcp")
	udpPort := findAvailablePort("udp")
	fmt.Printf("[StartHost] 选择端口: TCP=%d, UDP=%d\n", tcpPort, udpPort)

	// 保存端口到结构体（用于动态添加监听地址）
	n.tcpPort = tcpPort
	n.udpPort = udpPort

	// 构建监听地址列表：0.0.0.0 + 内网 IP
	listenAddrs := []string{
		fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", tcpPort),
		fmt.Sprintf("/ip4/0.0.0.0/udp/%d/quic-v1", udpPort),
	}
	// 追加内网 IP 的监听地址
	for _, ip := range localIPs {
		listenAddrs = append(listenAddrs,
			fmt.Sprintf("/ip4/%s/tcp/%d", ip, tcpPort),
			fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", ip, udpPort),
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

			if logEnabled {
				fmt.Printf("[AddrsFactory] 输入地址数量: %d\n", len(addrs))
				for i, addr := range addrs {
					fmt.Printf("[AddrsFactory] 输入[%d]: %s\n", i, addr.String())
				}
			}

			result := make([]multiaddr.Multiaddr, 0, len(addrs)+4)

			// 1. 保留原有地址（过滤 127.0.0.1，但保留中继地址和内网地址）
			for _, addr := range addrs {
				s := addr.String()
				if strings.Contains(s, "/ip4/127.0.0.1/") && !strings.Contains(s, "p2p-circuit") {
					continue
				}
				result = append(result, addr)
			}

			// 读取公网地址探测结果
			publicAddrMu.RLock()
			sIP, sPort := stunIP, stunPort
			hIP := httpIP
			publicAddrMu.RUnlock()

			// 2. STUN 探测的地址（最准确，优先）
			if sIP != "" && sPort > 0 {
				if ma, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", sIP, sPort)); err == nil {
					if !containsAddr(result, ma) {
						result = append(result, ma)
					}
				}
			}

			// 3. HTTP 探测的 IP + 本地端口（兜底）
			if hIP != "" {
				if ma, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/tcp/%d", hIP, tcpPort)); err == nil {
					if !containsAddr(result, ma) {
						result = append(result, ma)
					}
				}
				if ma, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", hIP, udpPort)); err == nil {
					if !containsAddr(result, ma) {
						result = append(result, ma)
					}
				}
			}

			if logEnabled {
				fmt.Printf("[AddrsFactory] 输出地址数量: %d\n", len(result))
				for i, addr := range result {
					fmt.Printf("[AddrsFactory] 输出[%d]: %s\n", i, addr.String())
				}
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
	n.initDHTLocked(relayAddrInfo)

	// 启动公网地址探测（STUN + HTTP 并行，异步执行）
	fmt.Println("正在探测公网地址...")
	go detectPublicAddresses()

	fmt.Printf("App Host 启动成功. 节点ID: %s\n", n.h.ID().String())
	for _, addr := range n.h.Addrs() {
		fmt.Printf("节点监听地址: %s\n", addr.String())
	}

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

// ClearPublicAddrCache 清空当前缓存的公网地址探测结果。
// 网络切换时应先清空旧值，再重新探测，避免旧公网地址污染新连接。
func (n *MobileNode) ClearPublicAddrCache() {
	clearPublicAddrCache()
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

	// 网络变化时先清空旧公网地址，避免 AddrsFactory 继续输出过期值。
	clearPublicAddrCache()

	// 获取当前内网 IP
	localIPs := getLocalIPsFromAnet()
	fmt.Printf("[RefreshListenAddrs] anet 发现的内网 IP: %v\n", localIPs)

	if len(localIPs) == 0 {
		fmt.Println("[RefreshListenAddrs] 未发现内网 IP，跳过内网监听更新，继续重新探测公网地址")
		go detectPublicAddresses()
		return nil
	}

	// 获取当前已监听的地址
	currentAddrs := n.h.Network().ListenAddresses()
	currentAddrSet := make(map[string]bool)
	for _, addr := range currentAddrs {
		currentAddrSet[addr.String()] = true
	}
	fmt.Printf("[RefreshListenAddrs] 当前监听地址: %v\n", currentAddrs)

	// 为新的内网 IP 添加监听
	addedCount := 0
	for _, ip := range localIPs {
		// TCP 地址
		tcpAddrStr := fmt.Sprintf("/ip4/%s/tcp/%d", ip, n.tcpPort)
		if !currentAddrSet[tcpAddrStr] {
			tcpAddr, err := multiaddr.NewMultiaddr(tcpAddrStr)
			if err != nil {
				fmt.Printf("[RefreshListenAddrs] 解析 TCP 地址失败: %v\n", err)
				continue
			}
			if err := n.h.Network().Listen(tcpAddr); err != nil {
				fmt.Printf("[RefreshListenAddrs] 监听 TCP %s 失败: %v\n", tcpAddrStr, err)
			} else {
				fmt.Printf("[RefreshListenAddrs] 成功添加 TCP 监听: %s\n", tcpAddrStr)
				addedCount++
			}
		}

		// QUIC 地址
		udpAddrStr := fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", ip, n.udpPort)
		if !currentAddrSet[udpAddrStr] {
			udpAddr, err := multiaddr.NewMultiaddr(udpAddrStr)
			if err != nil {
				fmt.Printf("[RefreshListenAddrs] 解析 UDP 地址失败: %v\n", err)
				continue
			}
			if err := n.h.Network().Listen(udpAddr); err != nil {
				fmt.Printf("[RefreshListenAddrs] 监听 QUIC %s 失败: %v\n", udpAddrStr, err)
			} else {
				fmt.Printf("[RefreshListenAddrs] 成功添加 QUIC 监听: %s\n", udpAddrStr)
				addedCount++
			}
		}
	}

	// 打印更新后的监听地址
	newAddrs := n.h.Network().ListenAddresses()
	fmt.Printf("[RefreshListenAddrs] 更新后监听地址数量: %d, 新增: %d\n", len(newAddrs), addedCount)
	for i, addr := range newAddrs {
		fmt.Printf("[RefreshListenAddrs] 监听[%d]: %s\n", i, addr.String())
	}

	// 重新探测公网地址（网络变化后公网 IP 可能也变了）
	go detectPublicAddresses()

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

func (n *MobileNode) initDHTLocked(relayInfo peer.AddrInfo) {
	if n.h == nil {
		return
	}
	if n.dht != nil {
		n.dht.Close()
		n.dht = nil
	}

	opts := []dht.Option{
		dht.Mode(dht.ModeClient),
	}
	if relayInfo.ID != "" {
		opts = append(opts, dht.BootstrapPeers(relayInfo))
	}

	routingDHT, err := dht.New(n.ctx, n.h, opts...)
	if err != nil {
		fmt.Printf("[DHT] 初始化失败: %v\n", err)
		return
	}
	n.dht = routingDHT

	go func() {
		bootstrapCtx, cancel := context.WithTimeout(n.ctx, 20*time.Second)
		defer cancel()
		if err := routingDHT.Bootstrap(bootstrapCtx); err != nil {
			fmt.Printf("[DHT] Bootstrap 失败: %v\n", err)
			return
		}
		fmt.Println("[DHT] Bootstrap 成功")
	}()
}

func (n *MobileNode) waitForDHTReadyLocked(trace string) error {
	if n == nil || n.dht == nil {
		return fmt.Errorf("dht unavailable")
	}
	if n.dht.RoutingTable().Size() > 0 {
		logConnectTrace(trace, "DHT ready routingPeers=%d", n.dht.RoutingTable().Size())
		return nil
	}

	logConnectTrace(trace, "DHT 路由表为空，开始预热等待...")
	refreshCh := n.dht.RefreshRoutingTable()
	warmupDeadline := time.Now().Add(2 * time.Second)

	for {
		if n.dht.RoutingTable().Size() > 0 {
			logConnectTrace(trace, "DHT ready routingPeers=%d", n.dht.RoutingTable().Size())
			return nil
		}
		if time.Now().After(warmupDeadline) {
			logConnectTrace(trace, "DHT not ready routingPeers=%d", n.dht.RoutingTable().Size())
			return fmt.Errorf("dht not ready")
		}

		select {
		case err, ok := <-refreshCh:
			if !ok {
				refreshCh = nil
				continue
			}
			if err != nil {
				logConnectTrace(trace, "DHT RefreshRoutingTable 失败: %v", err)
			}
			if n.dht.RoutingTable().Size() > 0 {
				logConnectTrace(trace, "DHT ready routingPeers=%d", n.dht.RoutingTable().Size())
				return nil
			}
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (n *MobileNode) discoverTargetAddrsLocked(trace string, targetPeerID peer.ID) ([]multiaddr.Multiaddr, error) {
	if n == nil || n.h == nil || n.dht == nil || targetPeerID == "" {
		return nil, fmt.Errorf("dht unavailable")
	}

	findCtx, cancel := context.WithTimeout(n.ctx, 8*time.Second)
	defer cancel()

	addrInfo, err := n.dht.FindPeer(findCtx, targetPeerID)
	if err != nil {
		logConnectTrace(trace, "DHT FindPeer 失败 target=%s err=%v", targetPeerID, err)
		return nil, fmt.Errorf("peer not found: %w", err)
	}
	if addrInfo.ID == "" || len(addrInfo.Addrs) == 0 {
		logConnectTrace(trace, "DHT FindPeer 未返回地址 target=%s", targetPeerID)
		return nil, fmt.Errorf("peer not found")
	}

	n.h.Peerstore().AddAddrs(addrInfo.ID, addrInfo.Addrs, peerstore.TempAddrTTL)
	logConnectTrace(trace, "DHT FindPeer 成功 target=%s addrs=%v", targetPeerID, multiaddrsToStrings(addrInfo.Addrs))
	return addrInfo.Addrs, nil
}

func (n *MobileNode) connectionDebugSummaryLocked() string {
	if n.h == nil {
		return "host=nil"
	}

	relayPeerID := ""
	relayConnectedness := "NotConnected"
	relayAddrCount := 0
	if n.relayPeer.ID != "" {
		relayPeerID = n.relayPeer.ID.String()
		relayConnectedness = connectednessToString(n.h.Network().Connectedness(n.relayPeer.ID))
		relayAddrCount = len(n.h.Peerstore().Addrs(n.relayPeer.ID))
	}

	targetPeerID := ""
	targetConnectedness := "NotConnected"
	targetAddrCount := 0
	targetConnCount := 0
	if n.targetPeer.ID != "" {
		targetPeerID = n.targetPeer.ID.String()
		targetConnectedness = connectednessToString(n.h.Network().Connectedness(n.targetPeer.ID))
		targetAddrCount = len(n.h.Peerstore().Addrs(n.targetPeer.ID))
		targetConnCount = len(n.h.Network().ConnsToPeer(n.targetPeer.ID))
	}

	return fmt.Sprintf(
		"relayPeer=%s relayConn=%s relayAddrCount=%d targetPeer=%s targetConn=%s targetAddrCount=%d targetConnCount=%d hpPeer=%s hpSuccess=%t directDialPeer=%s directDialSuccess=%t",
		relayPeerID,
		relayConnectedness,
		relayAddrCount,
		targetPeerID,
		targetConnectedness,
		targetAddrCount,
		targetConnCount,
		n.lastHolePunchPeerID,
		n.lastHolePunchSuccess,
		n.lastDirectDialPeerID,
		n.lastDirectDialSuccess,
	)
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

func (n *MobileNode) logConnectionSnapshot(prefix string) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	fmt.Printf("%s %s\n", prefix, n.connectionDebugSummaryLocked())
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

	info = &ConnectionInfo{
		Type:                "disconnected",
		PrimaryPath:         "disconnected",
		DirectPathSource:    "unknown",
		AvailablePathMask:   0,
		ProxyRunning:        n.proxySrv != nil,
		RemoteAddr:          "",
		IsRelay:             false,
		IsLan:               false,
		Connectedness:       "NotConnected",
		RelayConnectedness:  "NotConnected",
		TargetConnectedness: "NotConnected",
		DebugSummary:        "host=nil",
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
		if info.DirectPathSource == "holepunch" {
			info.Type = "direct_holepunch"
		} else {
			info.Type = "direct_public"
		}
		info.RemoteAddr = directAddr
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
	logger.Debugf("[GetConnectionInfo] 类型: %s, 远端: %s", info.Type, info.RemoteAddr)
	return info
}

// StartProxy 会启动本地HTTP代理服务器.
// proxyPort: 本地监听端口.
func (n *MobileNode) StartProxy(proxyPort int) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("StartProxy", r)
			err = fmt.Errorf("StartProxy panic: %v", r)
		}
	}()
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.proxySrv != nil {
		fmt.Println("Proxy already started")
		return nil
	}

	// 构造本地 HTTP 代理服务器，配置合理的超时以提升健壮性
	n.proxySrv = &http.Server{
		Addr:         fmt.Sprintf("127.0.0.1:%d", proxyPort),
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

	go func() {
		if err := n.proxySrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			// 端口占用时，明确提示，不做自动端口回退
			if strings.Contains(err.Error(), "address already in use") {
				fmt.Printf("Proxy端口被占用: %d\n", proxyPort)
			} else {
				fmt.Printf("Proxy server failed: %v\n", err)
			}
		}
	}()
	return nil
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
	fmt.Printf("Proxying request rid=%d %s %s to protocol %s\n", rid, r.Method, r.URL.Path, proto)

	stream, err := n.openStreamWithRecovery(h, targetPeer, proto, rid, r.ContentLength)
	if err != nil {
		n.logConnectionSnapshot(fmt.Sprintf("[Proxy] open stream 失败 rid=%d", rid))
		http.Error(w, fmt.Sprintf("failed to open stream: %v", err), http.StatusBadGateway)
		return
	}
	defer stream.Close()

	// 取消超时限制（大文件传输）
	stream.SetDeadline(time.Time{})

	// fmt.Printf("stream流程 1开始写流 rid=%d Method=%s Path=%s ContentLength=%d\n", rid, r.Method, r.URL.Path, r.ContentLength)

	if err := r.Write(stream); err != nil {
		fmt.Printf("Failed to write request rid=%d: %v\n", rid, err)
		http.Error(w, fmt.Sprintf("failed to write request: %v", err), http.StatusBadGateway)
		return
	}
	// fmt.Printf("stream流程 2结束写流 rid=%d\n", rid)

	// 读取响应阶段
	stream.SetReadDeadline(time.Now().Add(300 * time.Second))

	// fmt.Printf("stream流程 3开始读取响应 rid=%d...\n", rid)
	resp, err := http.ReadResponse(bufio.NewReader(stream), r)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to read response: %v", err), http.StatusBadGateway)
		return
	}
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
	if _, err := io.CopyBuffer(w, resp.Body, buf); err != nil {
		fmt.Printf("响应体拷贝失败 rid=%d err=%v\n", rid, err)
	}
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

func (n *MobileNode) currentRelayAddrLocked() string {
	if n.relayPeer.ID == "" || len(n.relayPeer.Addrs) == 0 {
		return ""
	}
	return n.relayPeer.Addrs[0].String() + "/p2p/" + n.relayPeer.ID.String()
}

func (n *MobileNode) connectTargetWithAddrsLocked(trace string, targetPeerID peer.ID, addrs []multiaddr.Multiaddr, source string) error {
	targetPeerAddrInfo := peer.AddrInfo{ID: targetPeerID, Addrs: addrs}
	logConnectTrace(trace, "阶段3 %s: target=%s addrCount=%d addrs=%v",
		source,
		targetPeerID,
		len(addrs),
		multiaddrsToStrings(addrs),
	)

	if n.targetPeer.ID != "" {
		if n.targetPeer.ID != targetPeerID {
			n.clearDirectPathTraceForPeerLocked(n.targetPeer.ID)
		}
		n.forceDisconnectPeer(n.targetPeer.ID, trace)
	}
	n.clearDirectPathTraceForPeerLocked(targetPeerID)
	n.clearPeerBackoff(targetPeerID)

	n.targetPeer = targetPeerAddrInfo
	n.h.Peerstore().ClearAddrs(targetPeerAddrInfo.ID)
	n.h.Peerstore().AddAddrs(targetPeerAddrInfo.ID, targetPeerAddrInfo.Addrs, peerstore.PermanentAddrTTL)

	connectCtx, connectCancel := context.WithTimeout(n.ctx, 10*time.Second)
	defer connectCancel()
	if err := n.h.Connect(connectCtx, targetPeerAddrInfo); err != nil {
		logConnectTrace(trace, "阶段3 %s 失败 class=%s err=%v snapshot=%s",
			source,
			classifyStreamError(err),
			err,
			n.connectionDebugSummaryLocked(),
		)
		return err
	}

	logConnectTrace(trace, "阶段3 %s 成功 snapshot=%s", source, n.connectionDebugSummaryLocked())
	return nil
}

func (n *MobileNode) resetTargetOnlyLocked(relayInfo peer.AddrInfo, targetPeerID peer.ID) error {
	if n.h == nil {
		return fmt.Errorf("host is nil")
	}
	if relayInfo.ID == "" {
		return fmt.Errorf("relay peer is empty")
	}

	relayConnectedness := n.h.Network().Connectedness(relayInfo.ID)
	if relayConnectedness != network.Connected && relayConnectedness != network.Limited {
		return fmt.Errorf("relay not connected")
	}

	targetAddrs, err := buildTargetRelayAddrs(relayInfo, targetPeerID)
	if err != nil {
		return err
	}

	targetPeerAddrInfo := peer.AddrInfo{ID: targetPeerID, Addrs: targetAddrs}
	fmt.Printf("[doConnect] Phase A reset target only: target=%s addrCount=%d snapshot=%s\n",
		targetPeerID,
		len(targetAddrs),
		n.connectionDebugSummaryLocked(),
	)

	if n.targetPeer.ID != "" && n.targetPeer.ID != targetPeerAddrInfo.ID {
		if err := n.h.Network().ClosePeer(n.targetPeer.ID); err != nil {
			fmt.Printf("[doConnect] Phase A 关闭旧 target 连接警告: %v\n", err)
		}
		n.clearDirectPathTraceForPeerLocked(n.targetPeer.ID)
		n.h.Peerstore().ClearAddrs(n.targetPeer.ID)
	}

	if err := n.h.Network().ClosePeer(targetPeerAddrInfo.ID); err != nil {
		fmt.Printf("[doConnect] Phase A 关闭当前 target 连接警告: %v\n", err)
	}
	n.clearDirectPathTraceForPeerLocked(targetPeerAddrInfo.ID)
	n.clearPeerBackoff(targetPeerID)
	n.h.Peerstore().ClearAddrs(targetPeerAddrInfo.ID)
	n.h.Peerstore().AddAddrs(targetPeerAddrInfo.ID, targetPeerAddrInfo.Addrs, peerstore.PermanentAddrTTL)
	n.targetPeer = targetPeerAddrInfo

	connectCtx, connectCancel := context.WithTimeout(n.ctx, 10*time.Second)
	defer connectCancel()
	if err := n.h.Connect(connectCtx, targetPeerAddrInfo); err != nil {
		fmt.Printf("[doConnect] Phase A target-only 失败 class=%s err=%v snapshot=%s\n",
			classifyStreamError(err),
			err,
			n.connectionDebugSummaryLocked(),
		)
		return err
	}

	fmt.Printf("[doConnect] Phase A target-only 成功 snapshot=%s\n", n.connectionDebugSummaryLocked())
	return nil
}

// releaseRelayReservation 释放中继预留
func (n *MobileNode) releaseRelayReservation(trace string) {
	// 先停止续订协程
	n.stopRelayRenewal()

	if n.relayReserv != nil && n.h != nil {
		logConnectTrace(trace, "正在释放中继预留...")

		// libp2p circuit v2的预留会在连接关闭时自动释放
		// 我们主要需要断开与中继的连接
		if n.relayPeer.ID != "" {
			if err := n.h.Network().ClosePeer(n.relayPeer.ID); err != nil {
				logConnectTrace(trace, "断开中继连接时出错: %v", err)
			} else {
				logConnectTrace(trace, "已断开中继连接: %s", n.relayPeer.ID)
			}
		}

		logConnectTrace(trace, "中继预留已清理")
		n.relayReserv = nil
		n.relayPeer = peer.AddrInfo{}
	}
}

// startRelayRenewal 启动中继预留自动续订协程
func (n *MobileNode) startRelayRenewal() {
	// 先停止旧的续订协程
	n.stopRelayRenewal()

	n.renewCtx, n.renewCancel = context.WithCancel(n.ctx)

	go func() {
		failCount := 0           // 连续失败次数
		retryDelay := 5          // 重试延迟（秒），指数退避
		const maxRetries = 5     // 最大连续失败次数
		const maxRetryDelay = 30 // 最大重试延迟（秒）

		for {
			n.mu.RLock()

			reserv := n.relayReserv  // reserv是 client.Reserve()的返回值
			relayInfo := n.relayPeer //中继信息
			h := n.h                 //host
			n.mu.RUnlock()

			if reserv == nil || h == nil || relayInfo.ID == "" {
				fmt.Println("[续订] 预留、主机或中继信息为空，退出续订协程")
				return
			}

			// 计算续订时间：到期前 60 秒续订
			renewAt := reserv.Expiration.Add(-60 * time.Second) //到期前60s的时间戳
			waitDur := time.Until(renewAt)                      //距离到期前还有久

			if waitDur <= 0 {
				waitDur = 10 * time.Second // 已过期或即将过期，10秒后重试
			}

			fmt.Printf("[续订] 中继预留到期时间: %v, 将在 %v 后续订\n", reserv.Expiration.Format("15:04:05"), waitDur.Round(time.Second))

			select {
			case <-n.renewCtx.Done():
				fmt.Println("[续订] 续订协程被取消")
				return
			case <-time.After(waitDur):
				// 执行续订
				fmt.Println("[续订] 开始续订中继预留...")

				n.mu.Lock()
				// 再次检查状态
				if n.h == nil || n.relayPeer.ID == "" {
					n.mu.Unlock()
					fmt.Println("[续订] 主机或中继信息已清空，退出")
					return
				}

				newReserv, err := client.Reserve(n.ctx, n.h, n.relayPeer)
				if err != nil {
					failCount++
					fmt.Printf("[续订] 中继续订失败 (%d/%d): %v\n", failCount, maxRetries, err)
					n.mu.Unlock()

					// 达到最大重试次数，停止续订
					if failCount >= maxRetries {
						fmt.Println("[续订] 连续失败次数过多，停止自动续订，等待下次 ConnectToRelay")
						return
					}

					// 指数退避重试
					select {
					case <-n.renewCtx.Done():
						return
					case <-time.After(time.Duration(retryDelay) * time.Second):
						// 增加延迟，最大 30 秒
						retryDelay = min(retryDelay*2, maxRetryDelay)
						continue
					}
				}

				// 续订成功，重置失败计数和延迟
				failCount = 0
				retryDelay = 5
				n.relayReserv = newReserv
				fmt.Printf("[续订] 中继续订成功，新到期时间: %v\n", newReserv.Expiration.Format("2006-01-02 15:04:05"))
				n.mu.Unlock()
			}
		}
	}()

	fmt.Println("[续订] 自动续订协程已启动")
}

// stopRelayRenewal 停止中继预留续订协程
func (n *MobileNode) stopRelayRenewal() {
	if n.renewCancel != nil {
		n.renewCancel()
		n.renewCancel = nil
		n.renewCtx = nil
		fmt.Println("[续订] 续订协程已停止")
	}
}

// DisconnectRelay 断开中继连接并停止自动续订（切换到 LAN 时调用）
// 不会关闭 libp2p 主机，只释放中继资源
func (n *MobileNode) DisconnectRelay() {
	n.mu.Lock()
	defer n.mu.Unlock()

	trace := n.nextConnectTraceLocked()
	logConnectTrace(trace, "断开中继连接（切换到 LAN 模式）...")
	n.releaseRelayReservation(trace)
	n.clearDirectPathTraceLocked()
	logConnectTrace(trace, "中继已断开，续订已停止")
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

	if n.dht != nil {
		if err := n.dht.Close(); err != nil {
			fmt.Printf("关闭 DHT 时出错: %v\n", err)
		}
		n.dht = nil
	}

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
	logConnectTrace(trace, "DisconnectTarget: 断开 target=%s", targetPeerID)

	n.forceDisconnectPeer(targetPeerID, trace)
	n.clearPeerBackoff(targetPeerID)
	n.clearDirectPathTraceForPeerLocked(targetPeerID)
	n.targetPeer = peer.AddrInfo{}

	logConnectTrace(trace, "DisconnectTarget: 完成 target=%s", targetPeerID)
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

	// 1. 先清 peerstore 中该节点的地址，阻止后台协程自动重连
	n.h.Peerstore().ClearAddrs(peerID)

	// 2. 逐条关闭所有连接（比 ClosePeer 更可控）
	conns := netw.ConnsToPeer(peerID)
	logConnectTrace(trace, "forceDisconnectPeer: start peer=%s connectedness=%s conns=%d", peerID, connectednessToString(netw.Connectedness(peerID)), len(conns))
	for _, conn := range conns {
		conn.Close()
	}

	// 3. 验证：如果还有残留连接（竞态），再关一次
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
func (n *MobileNode) doConnect(relayAddr string, nasPeerID string, force bool) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	trace := n.nextConnectTraceLocked()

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

	// ======== 阶段 1：建立中继连接 ========
	logConnectTrace(trace, "阶段1 建立中继连接")

	if force {
		// 强制模式：检查中继是否仍然健康
		// 如果中继连接活着且预留未过期，说明上一轮刚建好的，不拆（避免烧 rate limit 配额）
		relayState := netw.Connectedness(relayInfo.ID)
		relayConnected := relayState == network.Connected || relayState == network.Limited
		reserveValid := n.relayReserv != nil && n.relayReserv.Expiration.After(time.Now())

		if relayConnected && reserveValid {
			logConnectTrace(trace, "强制模式，但中继连接+预留仍有效（到期: %s），跳过中继重建",
				n.relayReserv.Expiration.Format("15:04:05"))
		} else {
			// 中继不健康，需要完全重建
			logConnectTrace(trace, "强制模式，中继需重建 (connected=%v, reserveValid=%v)", relayConnected, reserveValid)
			n.forceDisconnectPeer(relayInfo.ID, trace)
			n.clearPeerBackoff(relayInfo.ID)
			n.relayReserv = nil // 旧预留无效
			logConnectTrace(trace, "等待 relay 清理旧连接: %v", relayReconnectCooldown)
			time.Sleep(relayReconnectCooldown)

			logConnectTrace(trace, "重新连接中继...")
			if err := n.h.Connect(n.ctx, relayInfo); err != nil {
				logConnectTrace(trace, "连接中继失败: %v", err)
				return false, fmt.Errorf("连接中继失败: %v", err)
			}
			logConnectTrace(trace, "中继连接成功")
		}
	} else {
		// 非强制模式：先检查中继是否还活着
		connectedness := netw.Connectedness(relayInfo.ID)
		if connectedness != network.Connected && connectedness != network.Limited {
			// 中继已断开，需要重连
			logConnectTrace(trace, "中继已断开 (connectedness=%s)，重新连接...", connectednessToString(connectedness))
			n.clearPeerBackoff(relayInfo.ID)
			n.relayReserv = nil
			if err := n.h.Connect(n.ctx, relayInfo); err != nil {
				logConnectTrace(trace, "连接中继失败: %v", err)
				return false, fmt.Errorf("连接中继失败: %v", err)
			}
			logConnectTrace(trace, "中继重连成功")
		} else {
			logConnectTrace(trace, "中继状态: %s", connectednessToString(connectedness))
		}
	}

	// ======== 阶段 2：验证中继可用性（Reserve 作为探测） ========
	logConnectTrace(trace, "阶段2 验证中继可用性")

	// Reserve 成功 = 中继连接真的通了（不只是状态机显示 Connected）
	// 只在预留为空或已过期时才重新 Reserve（避免不必要的 Reserve 消耗速率配额）
	// 注意：阶段1 中，中继重建时已将 relayReserv 设为 nil，所以这里会自动触发
	// needReserve := n.relayReserv == nil || n.relayReserv.Expiration.Before(time.Now())
	// if needReserve {
	// 	reservation, rerr := client.Reserve(n.ctx, n.h, relayInfo)
	// 	if rerr != nil {
	// 		// Reserve 失败说明中继连接实际不可用
	// 		// 尝试一次：断开中继重连后再 Reserve
	// 		logConnectTrace(trace, "Reserve 失败，尝试重连中继后再 Reserve: %v", rerr)
	// 		n.forceDisconnectPeer(relayInfo.ID, trace)
	// 		n.clearPeerBackoff(relayInfo.ID)
	// 		n.relayReserv = nil
	// 		logConnectTrace(trace, "Reserve 失败后等待 relay 清理旧连接: %v", relayReconnectCooldown)
	// 		time.Sleep(relayReconnectCooldown)
	// 		if err := n.h.Connect(n.ctx, relayInfo); err != nil {
	// 			logConnectTrace(trace, "重连中继失败: %v", err)
	// 			return false, fmt.Errorf("重连中继失败: %v", err)
	// 		}
	// 		// 重连后再尝试 Reserve
	// 		reservation, rerr = client.Reserve(n.ctx, n.h, relayInfo)
	// 		if rerr != nil {
	// 			logConnectTrace(trace, "中继预留失败: %v", rerr)
	// 			return false, fmt.Errorf("中继预留失败: %v", rerr)
	// 		}
	// 	}
	// 	logConnectTrace(trace, "Reserve 成功，到期: %v", reservation.Expiration.Format("2006-01-02 15:04:05"))
	// 	n.relayReserv = reservation
	// } else {
	// 	logConnectTrace(trace, "预留仍有效，到期: %v", n.relayReserv.Expiration.Format("2006-01-02 15:04:05"))
	// }

	// 更新中继信息并启动续订
	// n.relayPeer = relayInfo
	// if n.relayReserv != nil {
	// 	n.startRelayRenewal()
	// }

	logConnectTrace(trace, "中继就绪 snapshot=%s", n.connectionDebugSummaryLocked())

	// ======== 阶段 3：连接目标 NAS ========
	logConnectTrace(trace, "阶段3 连接目标 NAS（自动优先，失败再 relay fallback）")

	if strings.TrimSpace(nasPeerID) == "" {
		logConnectTrace(trace, "完成（无目标）snapshot=%s", n.connectionDebugSummaryLocked())
		return true, nil
	}

	targetPeerID, err := peer.Decode(nasPeerID)
	if err != nil {
		logConnectTrace(trace, "解析NAS节点ID失败: %v", err)
		return false, fmt.Errorf("解析NAS节点ID失败: %v", err)
	}

	var connectErr error

	logConnectTrace(trace, "自动阶段 step1: 检查 DHT 是否就绪")
	if dhtReadyErr := n.waitForDHTReadyLocked(trace); dhtReadyErr != nil {
		logConnectTrace(trace, "自动阶段结果: dht_not_ready err=%v", dhtReadyErr)
		connectErr = dhtReadyErr
	} else {
		logConnectTrace(trace, "自动阶段 step2: DHT 已就绪，开始 FindPeer")
		discoveredAddrs, discoverErr := n.discoverTargetAddrsLocked(trace, targetPeerID)
		peerstoreAddrs := n.h.Peerstore().Addrs(targetPeerID)
		autoAddrs := mergeUniqueMultiaddrs(peerstoreAddrs, discoveredAddrs)
		logConnectTrace(trace, "自动阶段地址: peerstore=%d discovered=%d total=%d",
			len(peerstoreAddrs),
			len(discoveredAddrs),
			len(autoAddrs),
		)

		if discoverErr != nil {
			logConnectTrace(trace, "自动阶段结果: peer_not_found err=%v", discoverErr)
			connectErr = discoverErr
		} else {
			connectErr = n.connectTargetWithAddrsLocked(trace, targetPeerID, autoAddrs, "auto_discovery")
			if connectErr == nil {
				logConnectTrace(trace, "连接结果: auto_discovery")
				logConnectTrace(trace, "完成 snapshot=%s", n.connectionDebugSummaryLocked())
				return true, nil
			}
			logConnectTrace(trace, "自动阶段结果: auto_discovery_connect_failed err=%v", connectErr)
		}
	}

	relayAddrs, err := buildTargetRelayAddrs(relayInfo, targetPeerID)
	if err != nil {
		logConnectTrace(trace, "构造目标中继地址失败: %v", err)
		return false, err
	}
	logConnectTrace(trace, "自动阶段失败，进入 relay fallback err=%v relayAddrCount=%d", connectErr, len(relayAddrs))

	if err := n.connectTargetWithAddrsLocked(trace, targetPeerID, relayAddrs, "relay_fallback"); err != nil {
		errStr := err.Error()
		if strings.Contains(errStr, "NO_RESERVATION") {
			logConnectTrace(trace, "NAS 端无预留 (NO_RESERVATION)，不启动后台重获")
			return false, fmt.Errorf("NAS 节点未在中继注册 (NO_RESERVATION): %v", err)
		}
		if strings.Contains(errStr, "rate limit") {
			logConnectTrace(trace, "中继限流 (rate limit)，不启动后台重获")
			return false, fmt.Errorf("中继服务器限流 (rate limit): %v", err)
		}
		return false, fmt.Errorf("目标节点不可达: %v", err)
	}

	logConnectTrace(trace, "连接结果: relay_fallback")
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
}

// ============================================================================
// 地址探测函数
// ============================================================================

// detectPublicAddresses 并行执行 STUN 和 HTTP 探测
func detectPublicAddresses() {
	var wg sync.WaitGroup
	wg.Add(2)

	// STUN 探测（优先，能获取准确的 IP:Port）
	go func() {
		defer wg.Done()
		ip, port := detectWithSTUN()
		if ip != "" && port > 0 {
			publicAddrMu.Lock()
			stunIP = ip
			stunPort = port
			publicAddrMu.Unlock()
			fmt.Printf("🎯 STUN 探测成功: %s:%d\n", ip, port)
		}
	}()

	// HTTP 探测（兜底，只能获取 IP）
	go func() {
		defer wg.Done()
		ip := detectWithHTTP()
		if ip != "" {
			publicAddrMu.Lock()
			httpIP = ip
			publicAddrMu.Unlock()
			fmt.Printf("🌐 HTTP 探测成功: %s\n", ip)
		}
	}()

	wg.Wait()
	fmt.Println("公网地址探测完成")
}

// detectWithSTUN 使用 STUN 协议探测公网 IP:Port
func detectWithSTUN() (string, int) {
	// 公共 STUN 服务器列表
	stunServers := []string{
		"stun.l.google.com:19302",
		"stun1.l.google.com:19302",
		"stun.cloudflare.com:3478",
		"stun.stunprotocol.org:3478",
	}

	for _, server := range stunServers {
		ip, port, err := doSTUNRequest(server)
		if err == nil && ip != "" && port > 0 {
			return ip, port
		}
		fmt.Printf("STUN %s 失败: %v\n", server, err)
	}
	return "", 0
}

// doSTUNRequest 执行单个 STUN 请求
func doSTUNRequest(serverAddr string) (string, int, error) {
	// 创建 UDP 连接
	conn, err := net.Dial("udp", serverAddr)
	if err != nil {
		return "", 0, fmt.Errorf("连接失败: %w", err)
	}
	defer conn.Close()

	// 设置超时
	conn.SetDeadline(time.Now().Add(3 * time.Second))

	// 构建 STUN Binding Request
	message := stun.MustBuild(stun.TransactionID, stun.BindingRequest)

	// 发送请求
	if _, err := conn.Write(message.Raw); err != nil {
		return "", 0, fmt.Errorf("发送失败: %w", err)
	}

	// 读取响应
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		return "", 0, fmt.Errorf("读取失败: %w", err)
	}

	// 解析响应
	response := new(stun.Message)
	response.Raw = buf[:n]
	if err := response.Decode(); err != nil {
		return "", 0, fmt.Errorf("解析失败: %w", err)
	}

	// 提取 XOR-MAPPED-ADDRESS
	var xorAddr stun.XORMappedAddress
	if err := xorAddr.GetFrom(response); err != nil {
		// 尝试 MAPPED-ADDRESS
		var mappedAddr stun.MappedAddress
		if err := mappedAddr.GetFrom(response); err != nil {
			return "", 0, fmt.Errorf("无法获取地址: %w", err)
		}
		return mappedAddr.IP.String(), mappedAddr.Port, nil
	}

	return xorAddr.IP.String(), xorAddr.Port, nil
}

// detectWithHTTP 使用 HTTP 服务探测公网 IP（兜底）
func detectWithHTTP() string {
	client := &http.Client{Timeout: 5 * time.Second}
	services := []string{
		"https://api.ipify.org",
		"https://ifconfig.me/ip",
		"https://icanhazip.com",
	}

	for _, svc := range services {
		resp, err := client.Get(svc)
		if err != nil {
			continue
		}

		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			continue
		}

		ipStr := trimWhitespace(string(body))
		if ip := net.ParseIP(ipStr); ip != nil && ip.To4() != nil {
			return ipStr
		}
	}
	return ""
}

// trimWhitespace 去除字符串首尾空白
func trimWhitespace(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\n' || s[0] == '\r' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\n' || s[len(s)-1] == '\r' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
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

// getLocalIPsFromAnet 使用 anet 库获取本地 IPv4 地址（Android 专用）
func getLocalIPsFromAnet() []string {
	var result []string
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
				result = append(result, ip4.String())
			}
		}
	}
	fmt.Printf("anet 发现内网 IP: %v\n", result)
	return result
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
