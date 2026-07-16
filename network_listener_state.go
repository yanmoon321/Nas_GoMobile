package nasapp

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/multiformats/go-multiaddr"
)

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

// containsAddr checks whether the address list already contains target.
func containsAddr(addrs []multiaddr.Multiaddr, target multiaddr.Multiaddr) bool {
	targetStr := target.String()
	for _, addr := range addrs {
		if addr.String() == targetStr {
			return true
		}
	}
	return false
}
