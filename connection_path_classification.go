package nasapp

import (
	"fmt"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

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

// targetPathSnapshot is derived only from currently open target connections.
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

func primaryPathForDirectSource(source string) string {
	if source == "holepunch" {
		return "direct_holepunch"
	}
	return "direct_public"
}
