package nasapp

import (
	"context"
	"fmt"
	"strings"

	"github.com/libp2p/go-libp2p/core/peer"
)

// ConnectToRelayV1 accepts a transaction-scoped connection command and starts
// its relay dial asynchronously. The matching path events carry the same ID.
func (n *MobileNode) ConnectToRelayV1(relayAddr string, nasPeerID string, connectionAttemptID string, trigger string) (*ConnectionCommandAckV1, error) {
	return n.startRelayConnectionV1(relayAddr, nasPeerID, connectionAttemptID, trigger, false)
}

// ReconnectToRelayV1 is the transaction-scoped equivalent of a forced relay
// reconnect after a confirmed network transition.
func (n *MobileNode) ReconnectToRelayV1(relayAddr string, nasPeerID string, connectionAttemptID string, trigger string) (*ConnectionCommandAckV1, error) {
	return n.startRelayConnectionV1(relayAddr, nasPeerID, connectionAttemptID, trigger, true)
}

func (n *MobileNode) startRelayConnectionV1(relayAddr string, nasPeerID string, connectionAttemptID string, trigger string, force bool) (*ConnectionCommandAckV1, error) {
	nasPeerID = strings.TrimSpace(nasPeerID)
	connectionAttemptID = strings.TrimSpace(connectionAttemptID)
	trigger = strings.TrimSpace(trigger)
	if nasPeerID == "" || connectionAttemptID == "" || trigger == "" {
		return nil, fmt.Errorf("v1 connection command requires target, attempt ID, and trigger")
	}
	n.mu.Lock()
	if n.h == nil || n.hostInstanceID == "" {
		n.mu.Unlock()
		return nil, fmt.Errorf("v1 connection command requires a running host")
	}
	if n.activeTargetAttemptID == connectionAttemptID {
		ack := &ConnectionCommandAckV1{
			SchemaVersion:       1,
			HostInstanceID:      n.hostInstanceID,
			ConnectionAttemptID: connectionAttemptID,
			Accepted:            false,
			Terminal:            false,
			Reason:              "attempt_mismatch",
		}
		n.mu.Unlock()
		return ack, nil
	}
	targetPeerID, err := peer.Decode(nasPeerID)
	if err != nil {
		n.mu.Unlock()
		return nil, fmt.Errorf("v1 connection command requires a valid target peer ID: %w", err)
	}

	hostInstanceID := n.hostInstanceID
	// A new transaction invalidates attribution capabilities from an older
	// transaction, including one that targeted a different physical Peer.
	n.directUpgradeAttributions = nil
	n.directUpgradeBindings = nil
	if force {
		// The new transaction is the network-generation boundary. Invalidate the
		// old DCUtR observation before publishing attempt B; waiting for the
		// serialized dial would leave a window where attempt A can still converge.
		n.clearDirectPathTraceForPeerLocked(targetPeerID)
	}
	n.activeTargetAttemptID = connectionAttemptID
	n.activeTargetAttemptPeerID = nasPeerID
	attemptCtx, internalAttemptID := n.beginRelayAttemptForTransaction(
		connectionAttemptID,
		nasPeerID,
		hostInstanceID,
	)
	n.mu.Unlock()

	go func() {
		defer n.finishRelayAttempt(internalAttemptID)
		if _, err := n.doConnectWithAttempt(
			relayAddr,
			nasPeerID,
			force,
			attemptCtx,
			connectionAttemptID,
			internalAttemptID,
		); err != nil {
			logConnectTrace("v1:"+connectionAttemptID, "connection command finished with error: %v", err)
		}
	}()

	return &ConnectionCommandAckV1{
		SchemaVersion:       1,
		HostInstanceID:      hostInstanceID,
		ConnectionAttemptID: connectionAttemptID,
		Accepted:            true,
		Terminal:            false,
		Reason:              "accepted",
	}, nil
}

// CancelRelayAttempt cancels only the active relay dial. It never stops the
// libp2p host, proxy, or an already-established LAN HTTP path.
func (n *MobileNode) CancelRelayAttempt() bool {
	n.relayAttemptMu.Lock()
	cancel := n.relayAttemptCancel
	n.relayAttemptCancel = nil
	n.relayAttemptMu.Unlock()
	if cancel == nil {
		return false
	}
	cancel()
	return true
}

func (n *MobileNode) beginRelayAttempt() (context.Context, uint64) {
	return n.beginRelayAttemptForTransaction("", "", "")
}

func (n *MobileNode) beginRelayAttemptForTransaction(
	connectionAttemptID string,
	targetPeerID string,
	hostInstanceID string,
) (context.Context, uint64) {
	attemptCtx, cancel := context.WithCancel(n.ctx)
	n.relayAttemptMu.Lock()
	previousCancel := n.relayAttemptCancel
	n.relayAttemptID++
	attemptID := n.relayAttemptID
	n.relayAttemptCancel = cancel
	n.relayAttemptTransactionID = strings.TrimSpace(connectionAttemptID)
	n.relayAttemptTargetPeerID = strings.TrimSpace(targetPeerID)
	n.relayAttemptHostInstanceID = strings.TrimSpace(hostInstanceID)
	n.relayAttemptMu.Unlock()
	if previousCancel != nil {
		previousCancel()
	}
	return attemptCtx, attemptID
}

// beginLegacyConnectionBoundaryLocked revokes v1-only attribution before a
// current legacy transaction mutates relay or target state. The caller must
// hold n.mu. Taking relayAttemptMu in the established n.mu -> relayAttemptMu
// order makes the current-attempt check and revocation atomic with v1 command
// acceptance.
func (n *MobileNode) beginLegacyConnectionBoundaryLocked(attemptCtx context.Context, internalAttemptID uint64) error {
	if err := attemptCtx.Err(); err != nil {
		return err
	}
	n.relayAttemptMu.Lock()
	defer n.relayAttemptMu.Unlock()
	if n.relayAttemptID != internalAttemptID || n.relayAttemptTransactionID != "" {
		return context.Canceled
	}
	if err := attemptCtx.Err(); err != nil {
		return err
	}
	n.activeTargetAttemptID = ""
	n.activeTargetAttemptPeerID = ""
	n.directUpgradeAttributions = nil
	n.directUpgradeBindings = nil
	return nil
}

// runRelaySideEffectForAttempt makes acceptance of a replacement attempt and
// a short destructive relay action mutually exclusive. Once attempt B has
// been accepted, attempt A can no longer begin another relay mutation.
func (n *MobileNode) runRelaySideEffectForAttempt(attemptCtx context.Context, attemptID uint64, sideEffect func()) error {
	if err := attemptCtx.Err(); err != nil {
		return err
	}
	n.relayAttemptMu.Lock()
	defer n.relayAttemptMu.Unlock()
	if n.relayAttemptID != attemptID {
		return context.Canceled
	}
	if err := attemptCtx.Err(); err != nil {
		return err
	}
	sideEffect()
	return nil
}

func (n *MobileNode) claimRelayAttemptCancellationTerminalLocked(attemptID uint64) bool {
	if attemptID == 0 {
		return false
	}
	if n.relayAttemptCancellationTerminals == nil {
		n.relayAttemptCancellationTerminals = make(map[uint64]struct{})
	}
	if _, alreadyClaimed := n.relayAttemptCancellationTerminals[attemptID]; alreadyClaimed {
		return false
	}
	n.relayAttemptCancellationTerminals[attemptID] = struct{}{}
	return true
}

func (n *MobileNode) claimRelayAttemptCancellationTerminal(attemptID uint64) bool {
	n.relayAttemptMu.Lock()
	defer n.relayAttemptMu.Unlock()
	return n.claimRelayAttemptCancellationTerminalLocked(attemptID)
}

func (n *MobileNode) releaseRelayAttemptCancellationTerminal(attemptID uint64) {
	n.relayAttemptMu.Lock()
	defer n.relayAttemptMu.Unlock()
	delete(n.relayAttemptCancellationTerminals, attemptID)
}

func (n *MobileNode) finishRelayAttempt(attemptID uint64) {
	n.relayAttemptMu.Lock()
	defer n.relayAttemptMu.Unlock()
	delete(n.relayAttemptCancellationTerminals, attemptID)
	if n.relayAttemptID == attemptID {
		n.relayAttemptCancel = nil
		n.relayAttemptTransactionID = ""
		n.relayAttemptTargetPeerID = ""
		n.relayAttemptHostInstanceID = ""
	}
}

// CancelRelayAttemptV1 cancels only the in-flight relay dial that owns the
// supplied transaction ID. It never creates a new attempt or stops the host.
func (n *MobileNode) CancelRelayAttemptV1(connectionAttemptID string, targetPeerID string, trigger string) *ConnectionCommandAckV1 {
	connectionAttemptID = strings.TrimSpace(connectionAttemptID)
	targetPeerID = strings.TrimSpace(targetPeerID)
	trigger = strings.TrimSpace(trigger)
	n.mu.RLock()
	currentHostInstanceID := n.hostInstanceID
	n.mu.RUnlock()
	if connectionAttemptID == "" || targetPeerID == "" || trigger == "" {
		return &ConnectionCommandAckV1{SchemaVersion: 1, HostInstanceID: currentHostInstanceID, ConnectionAttemptID: connectionAttemptID, Reason: "invalid_arguments"}
	}

	n.relayAttemptMu.Lock()
	hostInstanceID := n.relayAttemptHostInstanceID
	if hostInstanceID == "" {
		hostInstanceID = currentHostInstanceID
	}
	activeAttemptID := n.relayAttemptTransactionID
	activeTargetPeerID := n.relayAttemptTargetPeerID
	cancel := n.relayAttemptCancel
	if activeAttemptID == "" || cancel == nil {
		n.relayAttemptMu.Unlock()
		return &ConnectionCommandAckV1{SchemaVersion: 1, HostInstanceID: hostInstanceID, ConnectionAttemptID: connectionAttemptID, Reason: "not_active"}
	}
	if activeAttemptID != connectionAttemptID || activeTargetPeerID != targetPeerID {
		n.relayAttemptMu.Unlock()
		return &ConnectionCommandAckV1{SchemaVersion: 1, HostInstanceID: hostInstanceID, ConnectionAttemptID: connectionAttemptID, Reason: "attempt_mismatch"}
	}
	internalAttemptID := n.relayAttemptID
	if !n.claimRelayAttemptCancellationTerminalLocked(internalAttemptID) {
		n.relayAttemptMu.Unlock()
		return &ConnectionCommandAckV1{SchemaVersion: 1, HostInstanceID: hostInstanceID, ConnectionAttemptID: connectionAttemptID, Reason: "not_active"}
	}
	n.relayAttemptCancel = nil
	n.relayAttemptMu.Unlock()

	cancel()
	if !n.queueCancelledAttemptTerminal(hostInstanceID, connectionAttemptID, activeTargetPeerID) {
		n.releaseRelayAttemptCancellationTerminal(internalAttemptID)
		return &ConnectionCommandAckV1{SchemaVersion: 1, HostInstanceID: hostInstanceID, ConnectionAttemptID: connectionAttemptID, Reason: "terminal_unavailable"}
	}
	return &ConnectionCommandAckV1{SchemaVersion: 1, HostInstanceID: hostInstanceID, ConnectionAttemptID: connectionAttemptID, Accepted: true, Reason: "accepted"}
}

// queueCancelledAttemptTerminal synchronously hands the unique v1 terminal to
// the existing path-event dispatcher. A successful cancel acknowledgement is
// not returned until this handoff has completed.
func (n *MobileNode) queueCancelledAttemptTerminal(hostInstanceID string, connectionAttemptID string, targetPeerID string) bool {
	n.mu.Lock()
	if n.hostInstanceID != hostInstanceID {
		n.mu.Unlock()
		return false
	}
	handler, event, ok := n.captureTransportStateLocked(
		targetPeerID,
		"cancelled",
		"none",
		"",
		"cancel_command",
		connectionAttemptID,
	)
	if ok {
		n.clearActiveTargetAttemptIfCurrentLocked(connectionAttemptID)
	}
	n.mu.Unlock()
	if !ok {
		return false
	}
	n.enqueueTransportState(handler, event)
	return true
}
