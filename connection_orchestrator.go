package nasapp

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/libp2p/go-libp2p/core/peer"
)

// ConnectToRelay is the legacy gomobile ABI wrapper.
func (n *MobileNode) ConnectToRelay(relayAddr string, nasPeerID string) (ok bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			logRecoveredPanic("ConnectToRelay", r)
			ok = false
			err = fmt.Errorf("ConnectToRelay panic: %v", r)
		}
	}()
	return n.doConnect(relayAddr, nasPeerID, false)
}

// ReconnectToRelay is the legacy gomobile ABI wrapper for a forced transaction.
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
	if strings.TrimSpace(connectionAttemptID) == "" {
		if err := n.beginLegacyConnectionBoundaryLocked(attemptCtx, internalAttemptID); err != nil {
			n.mu.Unlock()
			n.connectMu.Unlock()
			return false, err
		}
	}
	trace := n.nextConnectTraceLocked()
	h := n.h
	hostInstanceID := n.hostInstanceID
	if n.hostStopping {
		n.mu.Unlock()
		n.connectMu.Unlock()
		return false, fmt.Errorf("Host lifecycle is stopping")
	}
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
		}
		n.mu.Unlock()

		// Reliable terminal delivery may wait for queue capacity. The completed
		// transaction must not retain the destructive side-effect lock.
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

	// Non-forced v1 attempts carrying only a target PeerID route through the
	// Host-owned PeerConnectionRegistry (peer ID discovery) instead of the
	// hard-coded legacy Relay A. Forced and explicit-relay transactions stay on
	// the legacy target-circuit path.
	if !force && strings.TrimSpace(relayAddr) == "" &&
		strings.TrimSpace(nasPeerID) != "" && strings.TrimSpace(connectionAttemptID) != "" {
		return n.connectViaPeerConnectionRegistry(attemptCtx, h, trace, nasPeerID, connectionAttemptID)
	}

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

	logConnectTrace(trace, "阶段1 建立中继连接")
	if force {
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
		connectedness := netw.Connectedness(relayInfo.ID)
		if shouldReconnectRelayForForcedTransaction(connectedness) {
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
