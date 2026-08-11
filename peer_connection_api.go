package nasapp

import (
	"context"
	"fmt"
	"strings"

	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	peerConnectionContractVersion = 1
	maxPeerConnectionRequestIDLen = 256
)

// PeerConnectionLeaseV1 is the gomobile-safe result for one logical Registry lease.
// LeaseID releases ownership; ProxyCapability only authorizes target-aware proxy requests.
type PeerConnectionLeaseV1 struct {
	SchemaVersion                int
	HostInstanceID               string
	LeaseID                      string
	ProxyCapability              string
	ProxyCapabilityExpiresAtUnix int64
	TargetPeerID                 string
	Purpose                      string
	IssuedAtUnix                 int64
}

func (n *MobileNode) GetPeerConnectionContractVersion() int {
	return peerConnectionContractVersion
}

func (n *MobileNode) AcquirePeerConnectionV1(
	targetPeerID string,
	purpose string,
	requestID string,
) (*PeerConnectionLeaseV1, error) {
	if n == nil {
		return nil, errPeerConnectionRegistryInvalid
	}
	targetPeerID = strings.TrimSpace(targetPeerID)
	requestID = strings.TrimSpace(requestID)
	parsedPurpose, ok := parsePeerConnectionPurpose(purpose)
	if targetPeerID == "" || requestID == "" || len(requestID) > maxPeerConnectionRequestIDLen || !ok {
		return nil, errPeerConnectionRegistryInvalid
	}
	target, err := peer.Decode(targetPeerID)
	if err != nil {
		return nil, fmt.Errorf("decode peer connection target: %w", err)
	}

	n.mu.RLock()
	runtime := n.identifyRuntime
	hostInstanceID := n.hostInstanceID
	available := n.h != nil && runtime != nil && runtime.hostInstanceID == hostInstanceID && !n.hostStopping
	n.mu.RUnlock()
	if !available {
		return nil, errPeerConnectionRegistryClosed
	}
	lease, err := runtime.acquirePeerConnection(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: parsedPurpose, requestID: requestID,
	})
	if err != nil {
		return nil, err
	}

	n.mu.RLock()
	stillCurrent := n.h != nil && n.identifyRuntime == runtime && n.hostInstanceID == hostInstanceID && !n.hostStopping
	n.mu.RUnlock()
	if !stillCurrent {
		_ = runtime.releasePeerConnection(lease.leaseID)
		return nil, errPeerConnectionRegistryClosed
	}
	return peerConnectionLeaseV1(hostInstanceID, lease), nil
}

func (n *MobileNode) ReleasePeerConnectionV1(leaseID string) error {
	if n == nil || strings.TrimSpace(leaseID) == "" {
		return nil
	}
	n.mu.RLock()
	runtime := n.identifyRuntime
	n.mu.RUnlock()
	if runtime == nil {
		return nil
	}
	return runtime.releasePeerConnection(strings.TrimSpace(leaseID))
}

func (n *MobileNode) RefreshPeerProxyCapabilityV1(leaseID string) (*PeerConnectionLeaseV1, error) {
	if n == nil || strings.TrimSpace(leaseID) == "" {
		return nil, errPeerConnectionProxyUnauthorized
	}
	n.mu.RLock()
	runtime := n.identifyRuntime
	hostInstanceID := n.hostInstanceID
	available := n.h != nil && runtime != nil && runtime.hostInstanceID == hostInstanceID && !n.hostStopping
	n.mu.RUnlock()
	if !available {
		return nil, errPeerConnectionProxyUnauthorized
	}
	lease, err := runtime.refreshPeerConnectionProxyCapability(strings.TrimSpace(leaseID))
	if err != nil {
		return nil, err
	}
	n.mu.RLock()
	stillCurrent := n.h != nil && n.identifyRuntime == runtime && n.hostInstanceID == hostInstanceID && !n.hostStopping
	n.mu.RUnlock()
	if !stillCurrent {
		return nil, errPeerConnectionProxyUnauthorized
	}
	return peerConnectionLeaseV1(hostInstanceID, lease), nil
}

func peerConnectionLeaseV1(hostInstanceID string, lease peerConnectionLease) *PeerConnectionLeaseV1 {
	return &PeerConnectionLeaseV1{
		SchemaVersion:                peerConnectionContractVersion,
		HostInstanceID:               hostInstanceID,
		LeaseID:                      lease.leaseID,
		ProxyCapability:              lease.proxyCapability,
		ProxyCapabilityExpiresAtUnix: lease.proxyExpiresAt.Unix(),
		TargetPeerID:                 lease.target.String(),
		Purpose:                      string(lease.purpose),
		IssuedAtUnix:                 lease.issuedAt.Unix(),
	}
}

func parsePeerConnectionPurpose(raw string) (peerConnectionPurpose, bool) {
	purpose := peerConnectionPurpose(strings.TrimSpace(raw))
	return purpose, isPeerConnectionPurpose(purpose)
}
