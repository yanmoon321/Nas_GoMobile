package nasapp

import (
	"fmt"

	"github.com/libp2p/go-libp2p/core/peer"
)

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
