package nasapp

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// MessageHandler is implemented by Kotlin and backs the existing /path_event
// bridge. It is deliberately not a second event channel or state store.
type MessageHandler interface {
	OnMessage(protocol string, message string)
}

// pathEventQueueCapacity bounds Go-to-Kotlin transport notifications. Flutter
// treats sequence numbers as monotonic rather than contiguous, so a dropped
// nonterminal observation cannot overwrite a newer accepted fact; cancellation
// terminals are never dropped.
const pathEventQueueCapacity = 64

type queuedPathEvent struct {
	handler MessageHandler
	event   PathEvent
}

func (n *MobileNode) shouldObservePathForPeer(peerID peer.ID) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if peerID == "" {
		return false
	}
	return peerID == n.targetPeer.ID || peerID == n.relayPeer.ID
}

func (n *MobileNode) emitTransportStateAsync(targetPeerID string, networkStatus string, issue string, issueDetail string, trigger string) {
	n.emitTransportStateAsyncForAttempt(targetPeerID, networkStatus, issue, issueDetail, trigger, "")
}

func (n *MobileNode) emitTransportStateAsyncForAttempt(targetPeerID string, networkStatus string, issue string, issueDetail string, trigger string, connectionAttemptID string) {
	if n == nil {
		return
	}

	n.mu.Lock()
	handler, event, ok := n.captureTransportStateLocked(targetPeerID, networkStatus, issue, issueDetail, trigger, connectionAttemptID)
	n.mu.Unlock()
	if ok {
		n.enqueueTransportState(handler, event)
	}
}

// emitTransportStateLocked snapshots a path event while the caller already
// owns n.mu. It must be used by long connection transactions so their event
// describes the relay path at that moment instead of a later direct path.
func (n *MobileNode) emitTransportStateLocked(targetPeerID string, networkStatus string, issue string, issueDetail string, trigger string) *queuedPathEvent {
	return n.emitTransportStateForAttemptLocked(targetPeerID, networkStatus, issue, issueDetail, trigger, "")
}

// emitTransportStateForAttemptLocked emits nonterminal observations without
// blocking while n.mu is held. A terminal is returned to the caller so it can
// be handed to the bounded dispatcher synchronously after releasing n.mu.
func (n *MobileNode) emitTransportStateForAttemptLocked(targetPeerID string, networkStatus string, issue string, issueDetail string, trigger string, connectionAttemptID string) *queuedPathEvent {
	if n == nil {
		return nil
	}
	handler, event, ok := n.captureTransportStateLocked(targetPeerID, networkStatus, issue, issueDetail, trigger, connectionAttemptID)
	if !ok {
		return nil
	}
	if requiresReliableTransportHandoff(event) {
		return &queuedPathEvent{handler: handler, event: event}
	}
	n.enqueueTransportState(handler, event)
	return nil
}

func requiresReliableTransportHandoff(event PathEvent) bool {
	return event.Terminal ||
		(event.SchemaVersion == 1 &&
			event.ConnectionAttemptID != "" &&
			event.NetworkStatus == "disconnected" &&
			event.Trigger == "connect_failed")
}

// captureTransportStateLocked reads mutable node state and therefore requires
// n.mu. The returned event is immutable and safe to dispatch after unlocking.
func (n *MobileNode) captureTransportStateLocked(targetPeerID string, networkStatus string, issue string, issueDetail string, trigger string, connectionAttemptID string) (MessageHandler, PathEvent, bool) {
	eventEpoch := n.pathEventEpoch
	eventSequence := n.pathEventSequence.Add(1)
	n.lastPathEventTargetID = strings.TrimSpace(targetPeerID)
	n.lastPathEventStatus = networkStatus
	n.lastPathEventIssue = issue
	n.lastPathEventDetail = issueDetail
	n.lastPathEventTrigger = trigger
	n.lastPathEventAtUnix = time.Now().UnixMilli()
	handler := n.msgHandler
	if handler == nil {
		return nil, PathEvent{}, false
	}
	info := n.getConnectionInfoLocked()
	if info != nil {
		n.lastPathEventPrimary = info.PrimaryPath
		n.lastPathEventRemote = info.RemoteAddr
	}

	if info == nil {
		return nil, PathEvent{}, false
	}

	resolvedTargetID := strings.TrimSpace(targetPeerID)
	if resolvedTargetID == "" {
		resolvedTargetID = info.TargetPeerID
	}

	primaryPath := info.PrimaryPath
	if primaryPath == "" || primaryPath == "disconnected" {
		primaryPath = "disconnected"
	}

	event := PathEvent{
		Type:                "transport_state",
		TargetPeerID:        resolvedTargetID,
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
		EventEpoch:          eventEpoch,
		EventSequence:       eventSequence,
	}
	metadata, hasMetadata := n.transportEventContractMetadataLocked(networkStatus)
	if strings.TrimSpace(connectionAttemptID) != "" {
		metadata, hasMetadata = n.transportEventContractMetadataForAttemptLocked(
			networkStatus,
			connectionAttemptID,
			resolvedTargetID,
		)
	}
	if hasMetadata {
		event.SchemaVersion = metadata.schemaVersion
		event.Kind = metadata.kind
		event.HostInstanceID = metadata.hostInstanceID
		event.ConnectionAttemptID = metadata.connectionAttemptID
		event.Terminal = metadata.terminal
	}
	if event.Source == "" {
		event.Source = "unknown"
	}
	return handler, event, true
}

func (n *MobileNode) enqueueTransportState(handler MessageHandler, event PathEvent) {
	if n == nil || n.pathEventQueue == nil {
		directPathLogf("drop transport state without dispatcher status=%s trigger=%s sequence=%d", event.NetworkStatus, event.Trigger, event.EventSequence)
		return
	}
	if requiresReliableTransportHandoff(event) {
		// A v1 cancellation or connection outcome must survive temporary Kotlin
		// backpressure. Callers create these handoffs under n.mu and enqueue only
		// after releasing the state lock.
		select {
		case n.pathEventQueue <- queuedPathEvent{handler: handler, event: event}:
		case <-n.pathEventStopChannel():
		}
		return
	}
	select {
	case n.pathEventQueue <- queuedPathEvent{handler: handler, event: event}:
	case <-n.pathEventStopChannel():
	default:
		directPathLogf("drop queued transport observation status=%s trigger=%s sequence=%d", event.NetworkStatus, event.Trigger, event.EventSequence)
	}
}

func (n *MobileNode) runPathEventDispatcher() {
	if n.pathEventDone != nil {
		defer close(n.pathEventDone)
	}
	for {
		select {
		case <-n.pathEventStopChannel():
			return
		default:
		}
		select {
		case <-n.pathEventStopChannel():
			return
		case queued := <-n.pathEventQueue:
			n.dispatchTransportState(queued.handler, queued.event)
		}
	}
}

func (n *MobileNode) pathEventStopChannel() <-chan struct{} {
	if n == nil || n.pathEventCtx == nil {
		return nil
	}
	return n.pathEventCtx.Done()
}

func (n *MobileNode) dispatchTransportState(handler MessageHandler, event PathEvent) {
	if handler == nil {
		return
	}
	payload, err := json.Marshal(event)
	if err != nil {
		directPathLogf("emit transport state failed marshal trigger=%s err=%v", event.Trigger, err)
		return
	}
	directPathLogf(
		"emit transport state status=%s trigger=%s target=%s path=%s issue=%s detail=%s",
		event.NetworkStatus,
		event.Trigger,
		event.TargetPeerID,
		event.PrimaryPath,
		event.Issue,
		event.IssueDetail,
	)
	handler.OnMessage(ProtocolPathEvent, string(payload))
}
