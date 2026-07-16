package nasapp

import (
	"fmt"
	"net"
	"sort"
	"strings"

	manet "github.com/multiformats/go-multiaddr/net"
)

type lanCandidate struct {
	ifaceName string
	ip        string
}

// getCurrentLANIPFromInterfaces reads the same manet.InterfaceMultiaddrs path
// that libp2p's address manager uses. Android reaches anet through the local
// go-multiaddr fork, while non-Android builds retain the standard net path.
func getCurrentLANIPFromInterfaces() string {
	candidates := getLANIPCandidatesFromInterfaces()
	if len(candidates) == 0 {
		fmt.Println("当前内网 IP: []")
		return ""
	}
	if len(candidates) == 1 {
		fmt.Printf("当前内网 IP: [%s]\n", candidates[0].ip)
		return candidates[0].ip
	}
	selected := selectCurrentLANIP(candidates, detectCurrentOutboundIPv4())
	fmt.Printf("当前内网 IP: [%s] (candidates=%v)\n", selected, formatLANCandidates(candidates))
	return selected
}

func selectCurrentLANIP(candidates []lanCandidate, preferred string) string {
	preferred = parseIPv4String(preferred)
	for _, candidate := range candidates {
		if candidate.ip == preferred {
			return candidate.ip
		}
	}
	if len(candidates) == 0 {
		return ""
	}
	return candidates[0].ip
}

// getLANIPCandidatesFromInterfaces is intentionally platform-neutral. The
// local go-multiaddr fork makes this call Android-safe without exposing anet
// implementation details to the MobileNode lifecycle.
func getLANIPCandidatesFromInterfaces() []lanCandidate {
	interfaceAddrs, err := manet.InterfaceMultiaddrs()
	if err != nil {
		fmt.Printf("InterfaceMultiaddrs 失败: %v\n", err)
		return nil
	}

	seen := make(map[string]struct{})
	result := make([]lanCandidate, 0, len(interfaceAddrs))
	for _, addr := range interfaceAddrs {
		ip, err := manet.ToIP(addr)
		if err != nil || ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
			continue
		}
		ip4 := ip.To4()
		if ip4 == nil || !ip4.IsPrivate() {
			continue
		}
		ipString := ip4.String()
		if _, exists := seen[ipString]; exists {
			continue
		}
		seen[ipString] = struct{}{}
		result = append(result, lanCandidate{ip: ipString})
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
	fmt.Printf("接口候选内网 IP: %v\n", formatLANCandidates(result))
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
