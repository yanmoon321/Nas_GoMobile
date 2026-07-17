package nasapp

import (
	"net/netip"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	p2prate "github.com/libp2p/go-libp2p/x/rate"
	manet "github.com/multiformats/go-multiaddr/net"
)

const (
	defaultUntrustedIPv4ConnectionBurst = 16
	trustedRelayConnectionBurst         = 64
	trustedRelayConnectionRPS           = 4.0
)

func newMobileConnectionRateLimiter(relays []peer.AddrInfo) *p2prate.Limiter {
	// Keep go-libp2p's loopback exemptions; every configured relay gets a
	// larger, still bounded bucket than untrusted remote addresses.
	prefixes := []p2prate.PrefixLimit{
		{Prefix: netip.MustParsePrefix("127.0.0.0/8"), Limit: p2prate.Limit{}},
		{Prefix: netip.MustParsePrefix("::1/128"), Limit: p2prate.Limit{}},
	}
	seen := make(map[netip.Prefix]struct{})
	for _, relay := range relays {
		for _, addr := range relay.Addrs {
			ip, err := manet.ToIP(addr)
			if err != nil {
				continue
			}
			parsed, ok := netip.AddrFromSlice(ip)
			if !ok {
				continue
			}
			parsed = parsed.Unmap()
			bits := 128
			if parsed.Is4() {
				bits = 32
			}
			prefix := netip.PrefixFrom(parsed, bits)
			if _, duplicate := seen[prefix]; duplicate {
				continue
			}
			seen[prefix] = struct{}{}
			prefixes = append(prefixes, p2prate.PrefixLimit{
				Prefix: prefix,
				Limit: p2prate.Limit{
					RPS:   trustedRelayConnectionRPS,
					Burst: trustedRelayConnectionBurst,
				},
			})
		}
	}

	return &p2prate.Limiter{
		NetworkPrefixLimits: prefixes,
		GlobalLimit:         p2prate.Limit{},
		SubnetRateLimiter: p2prate.SubnetLimiter{
			IPv4SubnetLimits: []p2prate.SubnetLimit{{
				PrefixLength: 32,
				Limit: p2prate.Limit{
					RPS:   0.2,
					Burst: defaultUntrustedIPv4ConnectionBurst,
				},
			}},
			IPv6SubnetLimits: []p2prate.SubnetLimit{
				{PrefixLength: 56, Limit: p2prate.Limit{RPS: 0.2, Burst: 16}},
				{PrefixLength: 48, Limit: p2prate.Limit{RPS: 0.5, Burst: 80}},
			},
			GracePeriod: time.Minute,
		},
	}
}

func newMobileResourceManager(relays []peer.AddrInfo) (network.ResourceManager, error) {
	limits := rcmgr.DefaultLimits
	libp2p.SetDefaultServiceLimits(&limits)
	return rcmgr.NewResourceManager(
		rcmgr.NewFixedLimiter(limits.AutoScale()),
		rcmgr.WithConnRateLimiters(newMobileConnectionRateLimiter(relays)),
	)
}
