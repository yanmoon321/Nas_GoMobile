package nasapp

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
)

// transportEventContractMetadata is attached only when an observation can be
// attributed to a started host and a specific target connection transaction.
type transportEventContractMetadata struct {
	schemaVersion       int
	kind                string
	hostInstanceID      string
	connectionAttemptID string
	terminal            bool
}

// resetTransportContractForNewHostLocked creates the identity and ordering
// boundary for one StartHost lifecycle. The caller must hold n.mu.
func (n *MobileNode) resetTransportContractForNewHostLocked() {
	n.resetTransportContractForHostLocked(uuid.NewString())
}

// resetTransportContractForHostLocked publishes a preallocated identity so
// Host-owned runtimes and transport events share one atomic lifecycle ID.
// The caller must hold n.mu.
func (n *MobileNode) resetTransportContractForHostLocked(hostInstanceID string) {
	n.hostInstanceID = hostInstanceID
	n.hostStopping = false
	n.pathEventEpoch = pathEventEpochCounter.Add(1)
	n.pathEventSequence.Store(0)
	n.activeTargetAttemptID = ""
	n.activeTargetAttemptPeerID = ""
	n.directUpgradeAttributions = nil
	n.directUpgradeBindings = nil
}

// transportEventContractMetadataLocked returns no metadata for legacy or
// un-attributed observations; those must never masquerade as v1 state events.
func (n *MobileNode) transportEventContractMetadataLocked(networkStatus string) (transportEventContractMetadata, bool) {
	return n.transportEventContractMetadataForAttemptLocked(
		networkStatus,
		n.activeTargetAttemptID,
		n.activeTargetAttemptPeerID,
	)
}

// transportEventContractMetadataForAttemptLocked preserves the producer's
// attempt attribution even when a newer transaction becomes active before a
// delayed terminal event is emitted. The caller must hold n.mu.
func (n *MobileNode) transportEventContractMetadataForAttemptLocked(
	networkStatus string,
	connectionAttemptID string,
	targetPeerID string,
) (transportEventContractMetadata, bool) {
	if n.hostInstanceID == "" || connectionAttemptID == "" || targetPeerID == "" {
		return transportEventContractMetadata{}, false
	}
	kind := "transport_state"
	terminal := false
	if networkStatus == "cancelled" {
		kind = "attempt_cancelled"
		terminal = true
	}
	return transportEventContractMetadata{
		schemaVersion:       1,
		kind:                kind,
		hostInstanceID:      n.hostInstanceID,
		connectionAttemptID: connectionAttemptID,
		terminal:            terminal,
	}, true
}

// clearActiveTargetAttemptIfCurrentLocked prevents a delayed terminal event
// from an older transaction clearing a newer active attempt. The caller must
// hold n.mu.
func (n *MobileNode) clearActiveTargetAttemptIfCurrentLocked(connectionAttemptID string) {
	if connectionAttemptID == "" || n.activeTargetAttemptID != connectionAttemptID {
		return
	}
	n.directUpgradeAttributions = nil
	n.directUpgradeBindings = nil
	n.activeTargetAttemptID = ""
	n.activeTargetAttemptPeerID = ""
}

// PathEvent is the payload sent through the existing /path_event bridge.
type PathEvent struct {
	SchemaVersion       int    `json:"schemaVersion,omitempty"`
	Kind                string `json:"kind,omitempty"`
	HostInstanceID      string `json:"hostInstanceId,omitempty"`
	ConnectionAttemptID string `json:"connectionAttemptId,omitempty"`
	RequestedAttemptID  string `json:"requestedAttemptId,omitempty"`
	Terminal            bool   `json:"terminal"`
	Type                string `json:"type"`
	TargetPeerID        string `json:"targetPeerId"`
	NetworkStatus       string `json:"networkStatus"`
	Connected           bool   `json:"connected"`
	PrimaryPath         string `json:"primaryPath"`
	PathTruth           string `json:"pathTruth"`
	ActivePath          string `json:"activePath"`
	RemoteAddr          string `json:"remoteAddr"`
	AvailablePathMask   int    `json:"availablePathMask"`
	RelayConnectedness  string `json:"relayConnectedness"`
	TargetConnectedness string `json:"targetConnectedness"`
	Issue               string `json:"connectionIssue"`
	IssueDetail         string `json:"connectionIssueDetail"`
	Source              string `json:"source"`
	Trigger             string `json:"trigger"`
	EventAtUnix         int64  `json:"eventAtUnix"`
	EventEpoch          uint64 `json:"eventEpoch"`
	EventSequence       uint64 `json:"eventSequence"`
}

func pathTruthFromPrimaryPath(primary string) string {
	switch primary {
	case "direct_lan":
		return "directLan"
	case "direct_holepunch":
		return "directHolepunch"
	case "direct_public":
		return "directPublic"
	case "relay":
		return "relay"
	default:
		return "none"
	}
}

func activePathFromPrimaryPath(primary string) string {
	switch primary {
	case "direct_lan":
		return "lan"
	case "direct_holepunch":
		return "holepunch"
	case "direct_public":
		return "publicDirect"
	case "relay":
		return "relay"
	default:
		return "none"
	}
}

// TransportCapabilitiesV1 is the read-only handshake used by Flutter to
// reattach to a native host that survived a Dart isolate restart.
type TransportCapabilitiesV1 struct {
	SchemaVersion             int
	TransportContractVersion  int
	HostInstanceID            string
	PeerID                    string
	InfrastructureMode        string
	RelayCandidateCount       int
	BootstrapCandidateCount   int
	DesiredRelayReservations  int
	InfrastructureFingerprint string
	// Active transaction identity is a read-only reattachment hint for a Dart
	// isolate restart. It never creates or replaces the Go transaction.
	ActiveConnectionAttemptID string
	ActiveTargetPeerID        string
}

func snapshotNetworkStatus(primaryPath string, lastEventStatus string) string {
	if primaryPath != "" && primaryPath != "disconnected" {
		return "connected"
	}
	switch lastEventStatus {
	case "connecting", "reconnecting":
		return lastEventStatus
	default:
		return "disconnected"
	}
}

// TransportSnapshotResponseV1 keeps the request identity separate from the
// observed snapshot identity. SnapshotJSON is decoded by the Android bridge.
type TransportSnapshotResponseV1 struct {
	SchemaVersion      int
	HostInstanceID     string
	RequestedAttemptID string
	Accepted           bool
	Reason             string
	SnapshotJSON       string
}

// GetTransportCapabilitiesV1 returns nil when this MobileNode has no running
// host. It never starts, stops, or refreshes the libp2p host.
func (n *MobileNode) GetTransportCapabilitiesV1() *TransportCapabilitiesV1 {
	if n == nil {
		return nil
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.h == nil || n.hostInstanceID == "" {
		return nil
	}
	capabilities := &TransportCapabilitiesV1{
		SchemaVersion:             1,
		TransportContractVersion:  1,
		HostInstanceID:            n.hostInstanceID,
		PeerID:                    n.h.ID().String(),
		InfrastructureMode:        n.activeInfrastructureMode,
		RelayCandidateCount:       n.activeRelayCandidateCount,
		BootstrapCandidateCount:   n.activeBootstrapCandidateCount,
		DesiredRelayReservations:  n.activeDesiredRelayReservations,
		InfrastructureFingerprint: n.activeInfrastructureFingerprint,
	}
	if n.activeTargetAttemptID != "" && n.activeTargetAttemptPeerID != "" {
		capabilities.ActiveConnectionAttemptID = n.activeTargetAttemptID
		capabilities.ActiveTargetPeerID = n.activeTargetAttemptPeerID
	}
	return capabilities
}

// GetTransportSnapshotV1 returns a one-shot observation for the current
// transaction. It never dials, refreshes listeners, or changes path state.
func (n *MobileNode) GetTransportSnapshotV1(connectionAttemptID string, targetPeerID string, trigger string) *TransportSnapshotResponseV1 {
	connectionAttemptID = strings.TrimSpace(connectionAttemptID)
	targetPeerID = strings.TrimSpace(targetPeerID)
	trigger = strings.TrimSpace(trigger)
	if n == nil {
		return nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.h == nil || n.hostInstanceID == "" {
		return nil
	}
	response := &TransportSnapshotResponseV1{
		SchemaVersion:      1,
		HostInstanceID:     n.hostInstanceID,
		RequestedAttemptID: connectionAttemptID,
		Accepted:           false,
		Reason:             "invalid_request",
	}
	if connectionAttemptID == "" || targetPeerID == "" || trigger == "" {
		return response
	}
	if n.activeTargetAttemptID == "" {
		response.Reason = "no_active_attempt"
		return response
	}
	if n.activeTargetAttemptID != connectionAttemptID || n.activeTargetAttemptPeerID != targetPeerID {
		response.Reason = "attempt_mismatch"
		return response
	}

	info := n.getConnectionInfoLocked()
	if info == nil {
		response.Reason = "host_not_running"
		return response
	}
	issue := info.ConnectionIssue
	if issue == "" {
		issue = "none"
	}
	issueDetail := info.ConnectionIssueDetail
	if issue == "none" {
		issueDetail = ""
	}
	primaryPath := info.PrimaryPath
	if primaryPath == "" {
		primaryPath = "disconnected"
	}
	networkStatus := snapshotNetworkStatus(primaryPath, n.lastPathEventStatus)
	eventSequence := n.pathEventSequence.Load()
	if eventSequence == 0 {
		// A snapshot is an observation of the current live-event watermark, not
		// another event on /path_event. Reserve the initial positive watermark
		// only when the host has not published any event yet.
		eventSequence = 1
		n.pathEventSequence.Store(eventSequence)
	}
	event := PathEvent{
		SchemaVersion:       1,
		Kind:                "transport_snapshot",
		HostInstanceID:      n.hostInstanceID,
		ConnectionAttemptID: n.activeTargetAttemptID,
		RequestedAttemptID:  connectionAttemptID,
		Type:                "transport_snapshot",
		TargetPeerID:        targetPeerID,
		NetworkStatus:       networkStatus,
		Connected:           networkStatus == "connected",
		PrimaryPath:         primaryPath,
		PathTruth:           pathTruthFromPrimaryPath(primaryPath),
		ActivePath:          activePathFromPrimaryPath(primaryPath),
		RemoteAddr:          info.RemoteAddr,
		AvailablePathMask:   info.AvailablePathMask,
		RelayConnectedness:  info.RelayConnectedness,
		TargetConnectedness: info.TargetConnectedness,
		Issue:               issue,
		IssueDetail:         issueDetail,
		Source:              info.DirectPathSource,
		Trigger:             trigger,
		EventAtUnix:         time.Now().UnixMilli(),
		EventEpoch:          n.pathEventEpoch,
		EventSequence:       eventSequence,
	}
	if event.Source == "" {
		event.Source = "unknown"
	}
	payload, err := json.Marshal(event)
	if err != nil {
		response.Reason = "unsupported"
		return response
	}
	response.Accepted = true
	response.Reason = "accepted"
	response.SnapshotJSON = string(payload)
	return response
}
