package nasapp

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/multiformats/go-multiaddr"
)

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
