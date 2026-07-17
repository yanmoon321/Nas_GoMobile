package nasapp

import (
	"net/netip"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestMobileConnectionRateLimiterKeepsTrustedRelayBurstBounded(t *testing.T) {
	limiter := newMobileConnectionRateLimiter([]peer.AddrInfo{{
		ID: peer.ID("relay"),
		Addrs: []ma.Multiaddr{
			ma.StringCast("/ip4/8.138.0.243/tcp/31003"),
			ma.StringCast("/ip4/8.138.0.243/udp/31003/quic-v1"),
		},
	}})

	var relayPrefixCount int
	for _, prefixLimit := range limiter.NetworkPrefixLimits {
		if prefixLimit.Prefix == netip.MustParsePrefix("8.138.0.243/32") {
			relayPrefixCount++
			if prefixLimit.RPS != trustedRelayConnectionRPS || prefixLimit.Burst != trustedRelayConnectionBurst {
				t.Fatalf("relay limit = %+v, want RPS %v and burst %d", prefixLimit.Limit, trustedRelayConnectionRPS, trustedRelayConnectionBurst)
			}
		}
	}
	if relayPrefixCount != 1 {
		t.Fatalf("relay prefix count = %d, want 1 for TCP and QUIC on the same IP", relayPrefixCount)
	}

	relayIP := netip.MustParseAddr("8.138.0.243")
	for attempt := 0; attempt < trustedRelayConnectionBurst; attempt++ {
		if !limiter.Allow(relayIP) {
			t.Fatalf("trusted relay attempt %d was rate limited before burst %d", attempt+1, trustedRelayConnectionBurst)
		}
	}
	if limiter.Allow(relayIP) {
		t.Fatalf("trusted relay attempt above burst %d was not rate limited", trustedRelayConnectionBurst)
	}
}

func TestMobileConnectionRateLimiterPreservesDefaultLimitForOtherIPs(t *testing.T) {
	limiter := newMobileConnectionRateLimiter([]peer.AddrInfo{{
		ID: peer.ID("relay"),
		Addrs: []ma.Multiaddr{
			ma.StringCast("/ip4/8.138.0.243/tcp/31003"),
		},
	}})

	untrustedIP := netip.MustParseAddr("203.0.113.10")
	for attempt := 0; attempt < defaultUntrustedIPv4ConnectionBurst; attempt++ {
		if !limiter.Allow(untrustedIP) {
			t.Fatalf("untrusted attempt %d was limited before the default burst", attempt+1)
		}
	}
	if limiter.Allow(untrustedIP) {
		t.Fatalf("untrusted attempt above default burst %d was not limited", defaultUntrustedIPv4ConnectionBurst)
	}
}

func TestMobileConnectionRateLimiterPreservesLoopbackAndIPv6Defaults(t *testing.T) {
	limiter := newMobileConnectionRateLimiter(nil)

	for attempt := 0; attempt < 100; attempt++ {
		if !limiter.Allow(netip.MustParseAddr("127.0.0.1")) {
			t.Fatalf("IPv4 loopback attempt %d was unexpectedly limited", attempt+1)
		}
		if !limiter.Allow(netip.MustParseAddr("::1")) {
			t.Fatalf("IPv6 loopback attempt %d was unexpectedly limited", attempt+1)
		}
	}

	untrustedIPv6 := netip.MustParseAddr("2001:db8::1")
	for attempt := 0; attempt < defaultUntrustedIPv4ConnectionBurst; attempt++ {
		if !limiter.Allow(untrustedIPv6) {
			t.Fatalf("untrusted IPv6 attempt %d was limited before the default /56 burst", attempt+1)
		}
	}
	if limiter.Allow(untrustedIPv6) {
		t.Fatalf("untrusted IPv6 attempt above default /56 burst %d was not limited", defaultUntrustedIPv4ConnectionBurst)
	}
}

func TestMobileConnectionRateLimiterTrustsEveryRelayInPool(t *testing.T) {
	limiter := newMobileConnectionRateLimiter([]peer.AddrInfo{
		{ID: peer.ID("relay-a"), Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.10/tcp/31003")}},
		{ID: peer.ID("relay-b"), Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.11/tcp/31003")}},
	})

	for _, relayIP := range []string{"192.0.2.10", "192.0.2.11"} {
		prefix := netip.MustParsePrefix(relayIP + "/32")
		found := false
		for _, prefixLimit := range limiter.NetworkPrefixLimits {
			if prefixLimit.Prefix == prefix {
				found = true
				if prefixLimit.RPS != trustedRelayConnectionRPS || prefixLimit.Burst != trustedRelayConnectionBurst {
					t.Fatalf("relay %s limit = %+v", relayIP, prefixLimit.Limit)
				}
			}
		}
		if !found {
			t.Fatalf("relay %s was not added to trusted prefixes", relayIP)
		}
	}
}
