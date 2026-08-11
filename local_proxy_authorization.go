package nasapp

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	proxyTargetPeerIDHeader       = "X-WXB-P2P-Target-Peer-ID"
	proxyLeaseIDHeader            = "X-WXB-P2P-Lease-ID"
	proxyCapabilityHeader         = "X-WXB-P2P-Capability"
	proxyPurposeHeader            = "X-WXB-P2P-Purpose"
	proxyStreamProtocolHeader     = "stream-protocol"
	legacyProxyTargetPeerIDHeader = "target-peer-id"

	maxProxyPeerIDHeaderLen  = 256
	maxProxyPurposeHeaderLen = 32
)

var (
	errProxyControlMalformed = errors.New("proxy control headers are malformed")
	errProxyControlForbidden = errors.New("proxy control capability is forbidden")
	proxyControlHeaderNames  = []string{
		proxyTargetPeerIDHeader,
		proxyLeaseIDHeader,
		proxyCapabilityHeader,
		proxyPurposeHeader,
	}
)

type proxyRequestRoute struct {
	targetPeerID   peer.ID
	purpose        peerConnectionPurpose
	hostInstanceID string
	targetAware    bool
	permit         *peerConnectionProxyPermit
}

func consumeProxyStreamProtocol(headers http.Header) (string, error) {
	values := headers.Values(proxyStreamProtocolHeader)
	headers.Del(proxyStreamProtocolHeader)
	if len(values) > 1 {
		return "", errProxyControlMalformed
	}
	if len(values) == 0 {
		return "/wxb_http", nil
	}
	if strings.TrimSpace(values[0]) == "" {
		return "", errProxyControlMalformed
	}
	return strings.TrimSpace(values[0]), nil
}

func (n *MobileNode) resolveProxyRequestRoute(
	ctx context.Context,
	headers http.Header,
	streamProtocol string,
) (proxyRequestRoute, error) {
	// The pre-Registry Mailbox header never had routing authority. Consume it
	// for compatibility, but never forward it or use it to select a Peer.
	headers.Del(legacyProxyTargetPeerIDHeader)
	values, targetAware, err := consumeTargetAwareProxyHeaders(headers)
	if err != nil {
		return proxyRequestRoute{targetAware: targetAware}, err
	}
	if !targetAware {
		if streamProtocol != "/wxb_http" {
			return proxyRequestRoute{}, errProxyControlForbidden
		}
		return proxyRequestRoute{}, nil
	}
	targetPeerID := values[proxyTargetPeerIDHeader]
	leaseID := values[proxyLeaseIDHeader]
	capability := values[proxyCapabilityHeader]
	purposeValue := values[proxyPurposeHeader]
	if len(targetPeerID) > maxProxyPeerIDHeaderLen ||
		len(leaseID) != peerConnectionCapabilityEncodedLen ||
		len(capability) != peerConnectionCapabilityEncodedLen ||
		len(purposeValue) > maxProxyPurposeHeaderLen {
		return proxyRequestRoute{targetAware: true}, errProxyControlMalformed
	}
	target, decodeErr := peer.Decode(targetPeerID)
	purpose, purposeOK := parsePeerConnectionPurpose(purposeValue)
	if decodeErr != nil || !purposeOK {
		return proxyRequestRoute{targetAware: true}, errProxyControlMalformed
	}
	n.mu.RLock()
	runtime := n.identifyRuntime
	hostInstanceID := n.hostInstanceID
	available := n.h != nil && runtime != nil && runtime.hostInstanceID == hostInstanceID && !n.hostStopping
	n.mu.RUnlock()
	if !available {
		return proxyRequestRoute{targetAware: true}, errProxyControlForbidden
	}
	permit, authErr := runtime.authorizePeerConnectionProxy(ctx, leaseID, capability, target, purpose, streamProtocol)
	if authErr != nil {
		return proxyRequestRoute{targetAware: true}, errProxyControlForbidden
	}
	n.mu.RLock()
	stillCurrent := n.h != nil && n.identifyRuntime == runtime && n.hostInstanceID == hostInstanceID && !n.hostStopping
	n.mu.RUnlock()
	if !stillCurrent {
		permit.close()
		return proxyRequestRoute{targetAware: true}, errProxyControlForbidden
	}
	return proxyRequestRoute{
		targetPeerID: permit.target, purpose: permit.purpose,
		hostInstanceID: hostInstanceID, targetAware: true, permit: permit,
	}, nil
}

func consumeTargetAwareProxyHeaders(headers http.Header) (map[string]string, bool, error) {
	values := make(map[string]string, len(proxyControlHeaderNames))
	present := 0
	defer func() {
		for _, name := range proxyControlHeaderNames {
			headers.Del(name)
		}
	}()
	for _, name := range proxyControlHeaderNames {
		headerValues := headers.Values(name)
		if len(headerValues) == 0 {
			continue
		}
		present++
		if len(headerValues) != 1 || strings.TrimSpace(headerValues[0]) == "" {
			return nil, true, errProxyControlMalformed
		}
		values[name] = strings.TrimSpace(headerValues[0])
	}
	if present == 0 {
		return nil, false, nil
	}
	if present != len(proxyControlHeaderNames) {
		return nil, true, errProxyControlMalformed
	}
	return values, true, nil
}

func isProxyPurposeProtocolAllowed(purpose peerConnectionPurpose, streamProtocol string) bool {
	if streamProtocol != "/wxb_http" {
		return false
	}
	return purpose == peerConnectionPurposeNAS || purpose == peerConnectionPurposeMailbox
}
