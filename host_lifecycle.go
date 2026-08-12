package nasapp

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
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
	PeerID                    string
	PrivKeyBytes              []byte
	IsNewKey                  bool
	P2pPort                   int
	HostInstanceID            string
	InfrastructureMode        string
	RelayCandidateCount       int
	BootstrapCandidateCount   int
	DesiredRelayReservations  int
	InfrastructureFingerprint string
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
	existingRuntime := n.identifyRuntime
	existingPrivateDHT := n.privateDHTRuntime
	runtimeEnabled := n.peerResolverTombstoneStore != nil
	existingHostStopping := n.hostStopping
	nodeUnavailable := n.nodeDisposing || n.nodeDisposed
	n.mu.RUnlock()
	if nodeUnavailable {
		return nil, fmt.Errorf("mobile node is disposing or disposed")
	}
	infrastructure, explicitInfrastructure, err := n.peerInfrastructureSnapshotLocked()
	if err != nil {
		return nil, fmt.Errorf("加载 Peer 基础设施配置失败: %w", err)
	}
	if len(infrastructure.bootstrapPool) > 0 && !runtimeEnabled {
		return nil, fmt.Errorf("BootstrapPool requires a configured PeerResolver store")
	}
	infrastructureMode := "legacy_fallback"
	if explicitInfrastructure {
		infrastructureMode = "explicit_pool"
	}
	infrastructureFingerprint, err := peerInfrastructureFingerprint(infrastructure)
	if err != nil {
		return nil, fmt.Errorf("计算 Peer 基础设施指纹失败: %w", err)
	}
	if existingHost != nil && existingHostID != "" {
		if existingHostStopping {
			return nil, fmt.Errorf("running Host lifecycle is stopping")
		}
		if existingRuntime != nil && (existingRuntime.hostInstanceID != existingHostID || !existingRuntime.isActive()) {
			return nil, fmt.Errorf("running Host has no active matching Identify runtime")
		}
		if runtimeEnabled && existingRuntime == nil {
			return nil, fmt.Errorf("running Host has no matching Identify runtime")
		}
		if runtimeEnabled && len(infrastructure.bootstrapPool) > 0 &&
			!existingPrivateDHT.matches(existingHost, existingHostID, infrastructureFingerprint) {
			return nil, fmt.Errorf("running Host has no matching private DHT runtime")
		}
		return &StartHostResult{
			PeerID:                    existingHost.ID().String(),
			IsNewKey:                  false,
			P2pPort:                   existingPort,
			HostInstanceID:            existingHostID,
			InfrastructureMode:        infrastructureMode,
			RelayCandidateCount:       len(infrastructure.relayPool),
			BootstrapCandidateCount:   len(infrastructure.bootstrapPool),
			DesiredRelayReservations:  infrastructure.desiredRelayReservations,
			InfrastructureFingerprint: infrastructureFingerprint,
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

	fmt.Printf("[StartHost] Peer 基础设施: mode=%s relayCandidates=%d bootstrapCandidates=%d desiredReservations=%d\n",
		infrastructureMode, len(infrastructure.relayPool), len(infrastructure.bootstrapPool), infrastructure.desiredRelayReservations)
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
			autorelay.WithBackoff(30*time.Second),
			// Static candidates are already trusted configuration. Waiting for
			// every candidate would delay relay availability for three minutes
			// whenever one configured relay is down during cold start.
			autorelay.WithMinCandidates(1),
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
	hostInstanceID := uuid.NewString()
	var privateDHTRuntime *privateDHTClientRuntime
	if n.peerResolverTombstoneStore != nil && len(infrastructure.bootstrapPool) > 0 {
		privateDHTRuntime, err = newPrivateDHTClientRuntime(
			hostCtx,
			h,
			infrastructure.bootstrapPool,
			hostInstanceID,
			infrastructureFingerprint,
		)
		if err != nil {
			hostCancel()
			_ = h.Close()
			return nil, fmt.Errorf("创建私有 DHT 运行时失败: %w", err)
		}
	}
	var identifyRuntime *identifyHostRuntime
	if n.peerResolverTombstoneStore != nil {
		identifyRuntime, err = newIdentifyHostRuntime(identifyHostRuntimeConfig{
			host:           h,
			hostInstanceID: hostInstanceID,
			tombstones:     n.peerResolverTombstoneStore,
			now:            time.Now,
			identifyTTL:    defaultHostIdentifyTTL,
			dhtFinder:      privateDHTRuntime,
		})
		if err != nil {
			if privateDHTRuntime != nil {
				_ = privateDHTRuntime.close(context.Background())
			}
			hostCancel()
			_ = h.Close()
			return nil, fmt.Errorf("创建 Identify 运行时失败: %w", err)
		}
	}

	n.mu.Lock()
	if n.h != nil || n.hostInstanceID != "" || n.identifyRuntime != nil || n.privateDHTRuntime != nil {
		n.mu.Unlock()
		if identifyRuntime != nil {
			_ = identifyRuntime.close(context.Background())
		}
		if privateDHTRuntime != nil {
			_ = privateDHTRuntime.close(context.Background())
		}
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
	n.identifyRuntime = identifyRuntime
	n.privateDHTRuntime = privateDHTRuntime
	n.hostLifecycleEverStarted = true
	n.activeInfrastructureMode = infrastructureMode
	n.activeRelayCandidateCount = len(infrastructure.relayPool)
	n.activeBootstrapCandidateCount = len(infrastructure.bootstrapPool)
	n.activeDesiredRelayReservations = infrastructure.desiredRelayReservations
	n.activeInfrastructureFingerprint = infrastructureFingerprint
	n.resetTransportContractForHostLocked(hostInstanceID)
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
		PeerID:                    h.ID().String(),
		PrivKeyBytes:              newPrivKeyBytes,
		IsNewKey:                  isNewKey,
		P2pPort:                   p2pPort,
		HostInstanceID:            hostInstanceID,
		InfrastructureMode:        infrastructureMode,
		RelayCandidateCount:       len(infrastructure.relayPool),
		BootstrapCandidateCount:   len(infrastructure.bootstrapPool),
		DesiredRelayReservations:  infrastructure.desiredRelayReservations,
		InfrastructureFingerprint: infrastructureFingerprint,
	}, nil
}

// Stop stops the node and proxy.
func (n *MobileNode) Stop() {
	if err := n.StopWithResult(); err != nil {
		fmt.Printf("停止节点失败: %v\n", err)
	}
}

// StopWithResult exposes lifecycle shutdown failure to platform bridges. A
// failed call leaves the same Host/runtime published so the bridge can retry.
func (n *MobileNode) StopWithResult() error {
	n.mu.RLock()
	timeout := n.lifecycleStopTimeout
	n.mu.RUnlock()
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return n.stopWithContext(ctx)
}

func (n *MobileNode) stopWithContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("stop context is nil")
	}
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()
	return n.stopWithContextLocked(ctx)
}

func (n *MobileNode) stopWithContextLocked(ctx context.Context) error {

	fmt.Println("正在停止节点...")
	n.mu.RLock()
	runtime := n.identifyRuntime
	privateDHTRuntime := n.privateDHTRuntime
	hostInstanceID := n.hostInstanceID
	runtimeEnabled := n.peerResolverTombstoneStore != nil
	bootstrapCandidateCount := n.activeBootstrapCandidateCount
	n.mu.RUnlock()
	if runtimeEnabled && runtime == nil && hostInstanceID != "" {
		return fmt.Errorf("configured Host has no Identify runtime")
	}
	if runtimeEnabled && bootstrapCandidateCount > 0 && privateDHTRuntime == nil && hostInstanceID != "" {
		return fmt.Errorf("configured Host has no private DHT runtime")
	}
	if runtime != nil && runtime.hostInstanceID != hostInstanceID {
		return fmt.Errorf("Identify runtime Host identity mismatch")
	}
	n.mu.Lock()
	if n.identifyRuntime != runtime || n.privateDHTRuntime != privateDHTRuntime || n.hostInstanceID != hostInstanceID {
		n.mu.Unlock()
		return fmt.Errorf("Host lifecycle changed while beginning Stop")
	}
	n.hostStopping = true
	// Close v1 event attribution at the same linearization point as new
	// acquire/permit rejection. A DCUtR event observed during drain is only a
	// diagnostic Host fact and must not revive the stopping main transaction.
	n.directUpgradeAttributions = nil
	n.directUpgradeBindings = nil
	n.mu.Unlock()
	// Reject new acquires/permits first, then drain HTTP handlers while their
	// Registry protections are still alive. Closing the Registry first creates
	// a window where an in-flight target-aware stream loses its protection.
	if err := n.StopProxy(); err != nil {
		return fmt.Errorf("关闭 HTTP 代理: %w", err)
	}
	if runtime != nil {
		if err := runtime.close(ctx); err != nil {
			return fmt.Errorf("close Identify runtime: %w", err)
		}
	}
	if privateDHTRuntime != nil {
		if err := privateDHTRuntime.close(ctx); err != nil {
			return fmt.Errorf("close private DHT runtime: %w", err)
		}
	}

	n.mu.Lock()
	h := n.h
	target := n.targetPeer
	relay := n.relayPeer
	cancel := n.cancel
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

	// Release relay and target resources using the detached host snapshot.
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

	// Close the detached host outside n.mu.
	if h != nil {
		fmt.Println("关闭 libp2p 主机...")
		if err := h.Close(); err != nil {
			return fmt.Errorf("关闭主机: %w", err)
		}
	}

	// Publish the stopped state only after every retryable close operation has
	// completed. Failures above retain the same stopping lifecycle for retry.
	n.mu.Lock()
	if n.h != h || n.hostInstanceID != hostInstanceID || n.identifyRuntime != runtime || n.privateDHTRuntime != privateDHTRuntime {
		n.mu.Unlock()
		return fmt.Errorf("Host lifecycle changed while stopping")
	}
	n.h = nil
	n.targetPeer = peer.AddrInfo{}
	n.relayPeer = peer.AddrInfo{}
	n.clearDirectPathTraceLocked()
	n.hostInstanceID = ""
	n.hostLifecycleToken = nil
	n.identifyRuntime = nil
	n.privateDHTRuntime = nil
	n.hostStopping = false
	n.activeInfrastructureMode = ""
	n.activeRelayCandidateCount = 0
	n.activeBootstrapCandidateCount = 0
	n.activeDesiredRelayReservations = 0
	n.activeInfrastructureFingerprint = ""
	n.activeTargetAttemptID = ""
	n.activeTargetAttemptPeerID = ""
	n.directUpgradeAttributions = nil
	n.directUpgradeBindings = nil
	n.mu.Unlock()

	fmt.Println("节点已完全停止")
	return nil
}

// DisposeWithResult permanently releases a MobileNode after its Host has
// stopped. Unlike Stop, a disposed node cannot be started again.
func (n *MobileNode) DisposeWithResult() error {
	if n == nil {
		return nil
	}
	n.lifecycleMu.Lock()
	n.mu.Lock()
	if n.nodeDisposed {
		done := n.pathEventDone
		n.mu.Unlock()
		n.lifecycleMu.Unlock()
		if done != nil {
			<-done
		}
		return nil
	}
	n.nodeDisposing = true
	n.mu.Unlock()

	if err := n.stopWithContextLocked(context.Background()); err != nil {
		n.lifecycleMu.Unlock()
		return err
	}

	n.mu.Lock()
	n.nodeDisposed = true
	n.nodeDisposing = false
	n.msgHandler = nil
	cancelDispatcher := n.pathEventCancel
	dispatcherDone := n.pathEventDone
	n.mu.Unlock()
	n.lifecycleMu.Unlock()
	if cancelDispatcher != nil {
		cancelDispatcher()
	}
	if dispatcherDone != nil {
		<-dispatcherDone
	}
	return nil
}
