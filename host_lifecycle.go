package nasapp

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	autonatv2 "github.com/libp2p/go-libp2p/p2p/protocol/autonatv2"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	"github.com/multiformats/go-multiaddr"
)

// StartHostResult is the gomobile-compatible host startup result.
type StartHostResult struct {
	PeerID         string
	PrivKeyBytes   []byte
	IsNewKey       bool
	P2pPort        int
	HostInstanceID string
}

// StartHost starts only the libp2p host and does not connect a target.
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

	// Keep gomobile from eliminating protocols reached through libp2p options.
	_ = holepunch.ErrClosed
	_ = holepunch.Protocol
	_ = holepunch.StreamTimeout
	_ = holepunch.ErrHolePunchActive
	_ = identify.ID
	_ = identify.HasConsistentTransport
	_ = autonatv2.ServiceName
	_ = autonatv2.ErrNoPeers
	_, _ = autonatv2.New(nil)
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

	var _ = holepunch.Protocol
	var _ = autonatv2.ServiceName

	var privKey crypto.PrivKey
	var newPrivKeyBytes []byte
	isNewKey := false

	if len(privKeyBytes) > 0 {
		var err error
		privKey, err = ParsePrivateKey(privKeyBytes)
		if err != nil {
			return nil, fmt.Errorf("私钥解析失败: %v", err)
		}
		fmt.Println("使用 Flutter 传入的私钥")
	} else {
		var err error
		privKey, _, err = crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("生成私钥失败: %v", err)
		}
		newPrivKeyBytes, err = crypto.MarshalPrivateKey(privKey)
		if err != nil {
			return nil, fmt.Errorf("序列化私钥失败: %v", err)
		}
		isNewKey = true
		fmt.Println("生成新私钥，Flutter 需要保存")
	}

	infrastructure, err := defaultPeerInfrastructureConfig()
	if err != nil {
		return nil, fmt.Errorf("加载 Peer 基础设施配置失败: %w", err)
	}
	resourceManager, err := newMobileResourceManager(infrastructure.relayPool)
	if err != nil {
		return nil, fmt.Errorf("创建移动端资源管理器失败: %w", err)
	}

	localIP := getCurrentLANIPFromInterfaces()
	setCurrentLANIP(localIP)
	fmt.Printf("[StartHost] 当前内网 IP: %s\n", localIP)

	p2pPort := findAvailablePortDual()
	tcpPort := p2pPort
	udpPort := p2pPort
	fmt.Printf("[StartHost] 选择统一端口: %d (TCP+UDP)\n", p2pPort)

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
		libp2p.EnableAutoRelayWithStaticRelays(
			infrastructure.relayPool,
			autorelay.WithNumRelays(infrastructure.desiredRelayReservations),
		),
		libp2p.EnableHolePunching(
			holepunch.WithTracer(&mobileHolePunchTracer{node: n, hostLifecycleToken: hostLifecycleToken}),
			holepunch.WithDirectConnectionValidator(
				newDirectConnectionValidator(3*time.Second),
			),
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
			// The factory is called while a host is being constructed. Its input
			// already contains listener addresses, so reading n.h would race a
			// later lifecycle replacement.
			listenerState := getListenerTransportState(addrs, nil, tcpPort, udpPort)

			if logEnabled {
				fmt.Printf("[AddrsFactory] 当前 LAN IP: %s\n", currentLANIP)
				fmt.Printf("[AddrsFactory] 当前监听快照: %s\n", listenerState.DebugString())
			}

			result := make([]multiaddr.Multiaddr, 0, len(addrs)+4)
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

			if logEnabled {
				fmt.Printf("[AddrsFactory] 已移除旧 LAN 地址: %v\n", removedLocalAddrs)
				fmt.Printf("[AddrsFactory] 已注入新 LAN 地址: %v\n", injectedLocalAddrs)
			}

			return result
		}),
	}

	// Build without n.mu. lifecycleMu prevents Stop or another StartHost from
	// overlapping this external operation.
	hostCtx, hostCancel := context.WithCancel(context.Background())
	h, err := libp2p.New(opts...)
	if err != nil {
		hostCancel()
		_ = resourceManager.Close()
		return nil, fmt.Errorf("创建主机失败: %v", err)
	}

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

	n.registerStreamHandlers(h)

	return &StartHostResult{
		PeerID:         h.ID().String(),
		PrivKeyBytes:   newPrivKeyBytes,
		IsNewKey:       isNewKey,
		P2pPort:        p2pPort,
		HostInstanceID: hostInstanceID,
	}, nil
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
