package nasapp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/peerstore/pstoremem"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	circuitclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	circuitrelay "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
	"github.com/multiformats/go-multiaddr"
)

type pathEventCaptureHandler struct {
	messages chan string
}

type lateConnectHost struct {
	host.Host
	network      *lateConnectNetwork
	lateConn     *closeTrackingConn
	dialStarted  chan struct{}
	releaseDial  <-chan struct{}
	connectError error
	once         sync.Once
}

func (h *lateConnectHost) Connect(_ context.Context, _ peer.AddrInfo) error {
	h.once.Do(func() { close(h.dialStarted) })
	<-h.releaseDial
	h.network.addLateConn(h.lateConn)
	return h.connectError
}

func (h *lateConnectHost) Network() network.Network {
	return h.network
}

type lateConnectNetwork struct {
	network.Network
	mu        sync.Mutex
	lateConns []*closeTrackingConn
}

func (n *lateConnectNetwork) addLateConn(conn *closeTrackingConn) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lateConns = append(n.lateConns, conn)
}

func (n *lateConnectNetwork) ConnsToPeer(target peer.ID) []network.Conn {
	conns := n.Network.ConnsToPeer(target)
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, conn := range n.lateConns {
		if !conn.closed.Load() {
			conns = append(conns, conn)
		}
	}
	return conns
}

type closeTrackingConn struct {
	network.Conn
	id     string
	closed atomic.Bool
}

func (c *closeTrackingConn) ID() string {
	return c.id
}

func (c *closeTrackingConn) Close() error {
	c.closed.Store(true)
	return nil
}

type closeSignalListener struct {
	net.Listener
	closed chan struct{}
	once   sync.Once
}

func (l *closeSignalListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

func (h *pathEventCaptureHandler) OnMessage(protocol string, message string) {
	if protocol == ProtocolPathEvent {
		h.messages <- message
	}
}

type blockingPathEventHandler struct {
	firstStarted  chan struct{}
	secondEntered chan struct{}
	release       <-chan struct{}
	startedOnce   sync.Once
	secondOnce    sync.Once
	calls         atomic.Int32
}

func (h *blockingPathEventHandler) OnMessage(protocol string, message string) {
	if protocol != ProtocolPathEvent {
		return
	}
	if h.calls.Add(1) == 1 {
		h.startedOnce.Do(func() { close(h.firstStarted) })
	} else {
		h.secondOnce.Do(func() { close(h.secondEntered) })
	}
	<-h.release
}

func TestCancelRelayAttemptCancelsOnlyActiveAttempt(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	attemptCtx, attemptID := node.beginRelayAttempt()
	if !node.CancelRelayAttempt() {
		t.Fatal("CancelRelayAttempt() = false, want true for an active attempt")
	}

	select {
	case <-attemptCtx.Done():
		if err := attemptCtx.Err(); err != context.Canceled {
			t.Fatalf("attempt context error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(time.Second):
		t.Fatal("active relay attempt was not cancelled")
	}

	node.finishRelayAttempt(attemptID)
	if node.CancelRelayAttempt() {
		t.Fatal("CancelRelayAttempt() = true after attempt finished, want false")
	}
}

func TestCancelledAttemptWaitingForConnectionLockDoesNotStart(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	handler := &pathEventCaptureHandler{messages: make(chan string, 1)}
	node.SetMessageHandler(handler)

	ctx, cancel := context.WithCancel(context.Background())
	node.connectMu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := node.doConnectWithAttempt("", "target", true, ctx, "attempt-a", 1)
		done <- err
	}()
	cancel()
	node.connectMu.Unlock()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("doConnectWithAttempt() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled attempt did not leave the connection queue")
	}
	select {
	case message := <-handler.messages:
		t.Fatalf("cancelled queued attempt published path event: %s", message)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestStopCancelsActiveRelayAttemptBeforeWaitingForConnectionLock(t *testing.T) {
	node := NewMobileNode()
	attemptCtx, attemptID := node.beginRelayAttemptForTransaction(
		"attempt-stop",
		"target-stop",
		"host-stop",
	)
	defer node.finishRelayAttempt(attemptID)

	node.connectMu.Lock()
	stopDone := make(chan struct{})
	go func() {
		node.Stop()
		close(stopDone)
	}()

	select {
	case <-attemptCtx.Done():
		if !errors.Is(attemptCtx.Err(), context.Canceled) {
			t.Fatalf("active attempt error = %v, want context.Canceled", attemptCtx.Err())
		}
	case <-time.After(250 * time.Millisecond):
		node.connectMu.Unlock()
		<-stopDone
		t.Fatal("Stop waited for connectMu before cancelling the active relay attempt")
	}

	node.connectMu.Unlock()
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after the connection transaction released its lock")
	}
}

func TestDisconnectRelayDoesNotSelfDeadlockWhilePublishingState(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	node.mu.Lock()
	node.targetPeer = peer.AddrInfo{ID: peer.ID("target-peer")}
	node.relayPeer = peer.AddrInfo{ID: peer.ID("relay-peer")}
	node.mu.Unlock()

	done := make(chan struct{})
	go func() {
		node.DisconnectRelay()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("DisconnectRelay self-deadlocked while publishing its path event")
	}

	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.relayPeer.ID != "" {
		t.Fatalf("relay peer remained after disconnect: %s", node.relayPeer.ID)
	}
}

func TestDisconnectRelayPreservesHostOwnedRelayConnection(t *testing.T) {
	relayHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new relay host: %v", err)
	}
	defer relayHost.Close()
	clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()
	relayInfo := peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()}
	if err := clientHost.Connect(context.Background(), relayInfo); err != nil {
		t.Fatalf("connect relay: %v", err)
	}

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = clientHost
	node.relayPeer = relayInfo
	node.mu.Unlock()
	node.DisconnectRelay()

	node.mu.RLock()
	relayBindingCleared := node.relayPeer.ID == ""
	node.mu.RUnlock()
	if !relayBindingCleared {
		t.Fatal("app relay binding remained after disconnect")
	}
	if got := clientHost.Network().Connectedness(relayHost.ID()); got != network.Connected {
		t.Fatalf("host-owned relay connectedness = %s, want Connected", got)
	}
}

func TestDisconnectObservationDoesNotBorrowNewerAttempt(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = "target-a"
	capturedAttemptID := node.captureDisconnectAttemptLocked("target-a")
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = "target-a"
	metadata, ok := node.transportEventContractMetadataForAttemptLocked(
		"disconnected",
		capturedAttemptID,
		"target-a",
	)
	node.mu.Unlock()

	if !ok {
		t.Fatal("disconnect observation lost the attempt captured at detach boundary")
	}
	if metadata.connectionAttemptID != "attempt-a" {
		t.Fatalf("disconnect attempt = %q, want attempt-a", metadata.connectionAttemptID)
	}
}

func TestDisconnectObservationWithoutOwnerCannotBorrowLaterAttempt(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	capturedAttemptID := node.captureDisconnectAttemptLocked("target-a")
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = "target-a"
	node.mu.Unlock()

	if capturedAttemptID != "" {
		t.Fatalf("unowned disconnect captured attempt %q, want empty", capturedAttemptID)
	}
}

func TestSelectCurrentLANIPPrefersTheActualOutboundInterfaceAddress(t *testing.T) {
	candidates := []lanCandidate{
		{ip: "192.168.1.20"},
		{ip: "10.0.0.7"},
	}

	if got := selectCurrentLANIP(candidates, "10.0.0.7"); got != "10.0.0.7" {
		t.Fatalf("selectCurrentLANIP() = %q, want route-selected candidate", got)
	}
	if got := selectCurrentLANIP(candidates, "172.16.0.8"); got != "192.168.1.20" {
		t.Fatalf("selectCurrentLANIP() = %q, want stable first candidate fallback", got)
	}
	if got := selectCurrentLANIP(nil, "10.0.0.7"); got != "" {
		t.Fatalf("selectCurrentLANIP(nil) = %q, want empty", got)
	}
}

func TestTransportPathEventsUseOneBoundedDispatcherForSlowHandler(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	release := make(chan struct{})
	handler := &blockingPathEventHandler{
		firstStarted:  make(chan struct{}),
		secondEntered: make(chan struct{}),
		release:       release,
	}
	node.SetMessageHandler(handler)

	node.emitTransportStateAsync("target", "connecting", "none", "", "first")
	select {
	case <-handler.firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first path event did not reach the handler")
	}

	for i := 0; i < 8; i++ {
		node.emitTransportStateAsync("target", "connecting", "none", "", "queued")
	}
	select {
	case <-handler.secondEntered:
		close(release)
		t.Fatal("slow path handler received a second concurrent callback")
	case <-time.After(150 * time.Millisecond):
		// A single worker keeps later events queued until the first callback returns.
	}

	close(release)
}

func TestStartHostContractStateCreatesFreshHostIdentityAndSequenceBaseline(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	firstHostID := node.hostInstanceID
	firstEpoch := node.pathEventEpoch
	node.pathEventSequence.Add(3)
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = "target-a"
	node.resetTransportContractForNewHostLocked()
	secondHostID := node.hostInstanceID
	secondEpoch := node.pathEventEpoch
	sequence := node.pathEventSequence.Load()
	attemptID := node.activeTargetAttemptID
	targetPeerID := node.activeTargetAttemptPeerID
	node.mu.Unlock()

	if firstHostID == "" || secondHostID == "" || firstHostID == secondHostID {
		t.Fatalf("host IDs = %q, %q; want distinct non-empty IDs", firstHostID, secondHostID)
	}
	if secondEpoch <= firstEpoch {
		t.Fatalf("epochs = %d, %d; want a new host-local epoch", firstEpoch, secondEpoch)
	}
	if sequence != 0 {
		t.Fatalf("sequence after host reset = %d, want 0", sequence)
	}
	if attemptID != "" || targetPeerID != "" {
		t.Fatalf("active transaction survived host reset: attempt=%q target=%q", attemptID, targetPeerID)
	}
}

func TestStartHostReusesRunningConnectionContractHostID(t *testing.T) {
	node := NewMobileNode()
	defer node.Stop()

	first, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("first StartHost() error = %v", err)
	}
	second, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("second StartHost() error = %v", err)
	}
	if first.HostInstanceID == "" || second.HostInstanceID == "" {
		t.Fatalf("StartHost host IDs = %q, %q; want non-empty values", first.HostInstanceID, second.HostInstanceID)
	}
	if first.HostInstanceID != second.HostInstanceID {
		t.Fatalf("StartHost host IDs = %q, %q; want the running host to be reused", first.HostInstanceID, second.HostInstanceID)
	}
	if first.PeerID != second.PeerID {
		t.Fatalf("StartHost peer IDs = %q, %q; want the running host to be reused", first.PeerID, second.PeerID)
	}
}

func TestStopThenStartHostCreatesNewConnectionContractHostID(t *testing.T) {
	node := NewMobileNode()

	first, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("first StartHost() error = %v", err)
	}
	node.Stop()
	if capabilities := node.GetTransportCapabilitiesV1(); capabilities != nil {
		t.Fatalf("capabilities after Stop = %+v, want nil", capabilities)
	}

	second, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("second StartHost() error = %v", err)
	}
	defer node.Stop()
	if first.HostInstanceID == "" || second.HostInstanceID == "" {
		t.Fatalf("StartHost host IDs = %q, %q; want non-empty values", first.HostInstanceID, second.HostInstanceID)
	}
	if first.HostInstanceID == second.HostInstanceID {
		t.Fatalf("StartHost host IDs = %q, %q; want a new identity after explicit Stop", first.HostInstanceID, second.HostInstanceID)
	}
}

func TestTransportCapabilitiesV1ReportsOnlyTheRunningHost(t *testing.T) {
	node := NewMobileNode()
	defer node.Stop()

	if capabilities := node.GetTransportCapabilitiesV1(); capabilities != nil {
		t.Fatalf("capabilities before StartHost = %+v, want nil", capabilities)
	}

	started, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	capabilities := node.GetTransportCapabilitiesV1()
	if capabilities == nil {
		t.Fatal("capabilities after StartHost = nil")
	}
	if capabilities.SchemaVersion != 1 || capabilities.TransportContractVersion != 1 {
		t.Fatalf("capabilities version = %+v, want v1", capabilities)
	}
	if capabilities.HostInstanceID != started.HostInstanceID || capabilities.PeerID != started.PeerID {
		t.Fatalf("capabilities = %+v, want active StartHost result %+v", capabilities, started)
	}
	if capabilities.InfrastructureMode != "legacy_fallback" || capabilities.RelayCandidateCount != 1 ||
		capabilities.BootstrapCandidateCount != 0 || capabilities.DesiredRelayReservations != 1 {
		t.Fatalf("capabilities infrastructure = %+v, want legacy fallback diagnostics", capabilities)
	}
	if capabilities.InfrastructureFingerprint == "" ||
		capabilities.InfrastructureFingerprint != started.InfrastructureFingerprint {
		t.Fatalf("capabilities fingerprint = %q, startup = %q", capabilities.InfrastructureFingerprint, started.InfrastructureFingerprint)
	}
	if capabilities.ActiveConnectionAttemptID != "" || capabilities.ActiveTargetPeerID != "" {
		t.Fatalf("capabilities without transaction = %+v, want empty transaction identity", capabilities)
	}

	node.mu.Lock()
	node.activeTargetAttemptID = "attempt-survived-dart-restart"
	node.activeTargetAttemptPeerID = "target-survived-dart-restart"
	node.mu.Unlock()

	capabilities = node.GetTransportCapabilitiesV1()
	if capabilities.ActiveConnectionAttemptID != "attempt-survived-dart-restart" ||
		capabilities.ActiveTargetPeerID != "target-survived-dart-restart" {
		t.Fatalf("capabilities transaction identity = %+v, want active target transaction", capabilities)
	}
}

func TestV1EventMetadataRequiresActiveHostBoundAttempt(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	node.mu.Lock()
	if _, ok := node.transportEventContractMetadataLocked("connected"); ok {
		node.mu.Unlock()
		t.Fatal("legacy event without a started host and attempt unexpectedly had v1 metadata")
	}
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = "target-a"
	metadata, ok := node.transportEventContractMetadataLocked("cancelled")
	node.mu.Unlock()

	if !ok {
		t.Fatal("active host-bound attempt did not produce v1 metadata")
	}
	if metadata.schemaVersion != 1 || metadata.kind != "attempt_cancelled" || !metadata.terminal {
		t.Fatalf("metadata = %+v, want terminal v1 cancellation", metadata)
	}
	if metadata.hostInstanceID == "" || metadata.connectionAttemptID != "attempt-a" {
		t.Fatalf("metadata IDs = %+v, want current host and attempt", metadata)
	}
}

func TestConnectionCommandV1PublicEntrypointsValidateBeforeStarting(t *testing.T) {
	tests := []struct {
		name string
		call func(*MobileNode) (*ConnectionCommandAckV1, error)
	}{
		{
			name: "connect rejects empty target",
			call: func(node *MobileNode) (*ConnectionCommandAckV1, error) {
				return node.ConnectToRelayV1("relay", " ", "attempt-a", "test")
			},
		},
		{
			name: "reconnect rejects empty attempt",
			call: func(node *MobileNode) (*ConnectionCommandAckV1, error) {
				return node.ReconnectToRelayV1("relay", "target", " ", "test")
			},
		},
		{
			name: "connect rejects empty trigger",
			call: func(node *MobileNode) (*ConnectionCommandAckV1, error) {
				return node.ConnectToRelayV1("relay", "target", "attempt-a", " ")
			},
		},
		{
			name: "reconnect rejects missing host",
			call: func(node *MobileNode) (*ConnectionCommandAckV1, error) {
				return node.ReconnectToRelayV1("relay", "target", "attempt-a", "test")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := NewMobileNode()
			defer node.cancel()

			ack, err := tt.call(node)
			if err == nil || ack != nil {
				t.Fatalf("command result ack=%+v err=%v, want nil acknowledgement and validation error", ack, err)
			}
			node.relayAttemptMu.Lock()
			started := node.relayAttemptID != 0 || node.relayAttemptCancel != nil
			node.relayAttemptMu.Unlock()
			if started {
				t.Fatal("invalid public command started a relay attempt")
			}
		})
	}
}

func TestConnectionCommandV1PublicEntrypointsEchoAttemptAndForceSemantics(t *testing.T) {
	tests := []struct {
		name              string
		attemptID         string
		wantNetworkStatus string
		call              func(*MobileNode, string, string) (*ConnectionCommandAckV1, error)
	}{
		{
			name:              "connect starts a non-forced transaction",
			attemptID:         "attempt-connect",
			wantNetworkStatus: "connecting",
			call: func(node *MobileNode, relayAddr string, targetPeerID string) (*ConnectionCommandAckV1, error) {
				return node.ConnectToRelayV1(relayAddr, targetPeerID, "attempt-connect", "test_connect")
			},
		},
		{
			name:              "reconnect starts a forced transaction",
			attemptID:         "attempt-reconnect",
			wantNetworkStatus: "reconnecting",
			call: func(node *MobileNode, relayAddr string, targetPeerID string) (*ConnectionCommandAckV1, error) {
				return node.ReconnectToRelayV1(relayAddr, targetPeerID, "attempt-reconnect", "test_reconnect")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, err := libp2p.New(libp2p.NoListenAddrs)
			if err != nil {
				t.Fatalf("new host: %v", err)
			}
			defer h.Close()

			relayIdentity, err := libp2p.New(libp2p.NoListenAddrs)
			if err != nil {
				t.Fatalf("new relay identity: %v", err)
			}
			defer relayIdentity.Close()
			targetIdentity, err := libp2p.New(libp2p.NoListenAddrs)
			if err != nil {
				t.Fatalf("new target identity: %v", err)
			}
			defer targetIdentity.Close()

			handler := &pathEventCaptureHandler{messages: make(chan string, 8)}
			node := NewMobileNode()
			defer node.cancel()
			node.SetMessageHandler(handler)
			node.mu.Lock()
			node.h = h
			node.resetTransportContractForNewHostLocked()
			hostInstanceID := node.hostInstanceID
			node.mu.Unlock()

			relayAddr := fmt.Sprintf("/ip4/192.0.2.1/tcp/31003/p2p/%s", relayIdentity.ID())
			ack, err := tt.call(node, relayAddr, targetIdentity.ID().String())
			if err != nil {
				t.Fatalf("public command: %v", err)
			}
			if ack == nil || !ack.Accepted || ack.Terminal || ack.SchemaVersion != 1 ||
				ack.HostInstanceID != hostInstanceID || ack.ConnectionAttemptID != tt.attemptID ||
				ack.Reason != "accepted" {
				t.Fatalf("public command acknowledgement = %+v", ack)
			}

			select {
			case message := <-handler.messages:
				var event PathEvent
				if err := json.Unmarshal([]byte(message), &event); err != nil {
					t.Fatalf("unmarshal initial event: %v", err)
				}
				if event.ConnectionAttemptID != tt.attemptID || event.HostInstanceID != hostInstanceID ||
					event.TargetPeerID != targetIdentity.ID().String() || event.NetworkStatus != tt.wantNetworkStatus ||
					event.Trigger != "connect_start" || event.Terminal {
					t.Fatalf("initial public-command event = %+v", event)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for public-command path event")
			}

			cancelAck := node.CancelRelayAttemptV1(tt.attemptID, targetIdentity.ID().String(), "test_cleanup")
			if !cancelAck.Accepted || cancelAck.ConnectionAttemptID != tt.attemptID {
				t.Fatalf("cleanup cancellation acknowledgement = %+v", cancelAck)
			}
		})
	}
}

func TestConnectionCommandV1PublicEntrypointsRejectDuplicateAttempt(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}

	node := NewMobileNode()
	defer node.Stop()
	node.mu.Lock()
	node.h = h
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-active"
	hostInstanceID := node.hostInstanceID
	node.mu.Unlock()

	ack, err := node.ConnectToRelayV1("relay", "target", "attempt-active", "test_duplicate")
	if err != nil {
		t.Fatalf("duplicate public command: %v", err)
	}
	if ack == nil || ack.Accepted || ack.ConnectionAttemptID != "attempt-active" ||
		ack.HostInstanceID != hostInstanceID || ack.Reason != "attempt_mismatch" {
		t.Fatalf("duplicate acknowledgement = %+v, want rejected attempt_mismatch", ack)
	}
	node.relayAttemptMu.Lock()
	started := node.relayAttemptID != 0 || node.relayAttemptCancel != nil
	node.relayAttemptMu.Unlock()
	if started {
		t.Fatal("duplicate public command started a second relay attempt")
	}
}

func TestV1EventMetadataPreservesExplicitCancelledAttemptAfterNewAttemptStarts(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = "target-b"
	metadata, ok := node.transportEventContractMetadataForAttemptLocked(
		"cancelled",
		"attempt-a",
		"target-a",
	)
	node.mu.Unlock()

	if !ok {
		t.Fatal("explicit cancelled attempt did not produce v1 metadata")
	}
	if metadata.connectionAttemptID != "attempt-a" || metadata.kind != "attempt_cancelled" || !metadata.terminal {
		t.Fatalf("metadata = %+v, want terminal metadata for attempt-a", metadata)
	}
}

func TestDirectUpgradeBindingCannotConvergeANewerAttempt(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	target := peer.ID("target-peer")
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = target.String()
	if !node.armDirectUpgradeAttributionLocked(target, "attempt-a") {
		node.mu.Unlock()
		t.Fatal("armDirectUpgradeAttributionLocked() = false, want current v1 attempt")
	}
	binding, ok := node.bindDirectUpgradeLocked(target)
	if !ok {
		node.mu.Unlock()
		t.Fatal("bindDirectUpgradeLocked() = false, want active attempt binding")
	}
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = target.String()
	stillCurrent := node.isDirectUpgradeBindingCurrentLocked(binding)
	node.mu.Unlock()

	if binding.connectionAttemptID != "attempt-a" || binding.targetPeerID != target.String() {
		t.Fatalf("binding = %+v, want attempt-a for target %s", binding, target)
	}
	if stillCurrent {
		t.Fatal("attempt-a direct upgrade remained current after attempt-b started")
	}
}

func TestAuxiliarySamePeerHolePunchCannotBindWithoutV1Attribution(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	target := peer.ID("target-peer")
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-main"
	node.activeTargetAttemptPeerID = target.String()
	_, bound := node.bindDirectUpgradeLocked(target)
	node.mu.Unlock()
	if bound {
		t.Fatal("PeerID equality alone attributed an auxiliary hole punch to main v1")
	}
}

func TestHostStoppingInvalidatesDirectUpgradeBinding(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	target := peer.ID("target-peer")
	binding := directUpgradeAttemptBinding{
		hostInstanceID:      "host-a",
		connectionAttemptID: "attempt-main",
		targetPeerID:        target.String(),
	}
	node.mu.Lock()
	node.hostInstanceID = binding.hostInstanceID
	node.activeTargetAttemptID = binding.connectionAttemptID
	node.activeTargetAttemptPeerID = binding.targetPeerID
	node.hostStopping = true
	current := node.isDirectUpgradeBindingCurrentLocked(binding)
	node.mu.Unlock()
	if current {
		t.Fatal("hostStopping accepted a direct-upgrade binding")
	}
}

func TestLateDirectDialObservationDoesNotClaimTheCurrentAttempt(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()

	target, err := peer.Decode("12D3KooWSW55axvM7DmXyT5UgksLo5VTnCMWLMPRsnQrrJN16uWt")
	if err != nil {
		t.Fatalf("decode target: %v", err)
	}
	node := NewMobileNode()
	defer node.cancel()
	node.h = h
	node.SetMessageHandler(&pathEventCaptureHandler{messages: make(chan string, 1)})
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	// The tracer has no direct-dial start callback. This result could belong to
	// attempt A, so the currently active B must not claim it.
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = target.String()
	node.mu.Unlock()

	tracer := &mobileHolePunchTracer{node: node}
	tracer.Trace(&holepunch.Event{
		Remote: target,
		Type:   holepunch.DirectDialEvtT,
		Evt:    &holepunch.DirectDialEvt{Success: true},
	})

	select {
	case message := <-node.msgHandler.(*pathEventCaptureHandler).messages:
		t.Fatalf("late direct dial emitted an attributed path event: %s", message)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestSuccessfulHolePunchTraceDoesNotSelfDeadlock(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	target := peer.ID("target-peer")
	binding := directUpgradeAttemptBinding{
		hostInstanceID:      "host-a",
		connectionAttemptID: "attempt-a",
		targetPeerID:        target.String(),
	}
	node.mu.Lock()
	node.hostInstanceID = binding.hostInstanceID
	node.activeTargetAttemptID = binding.connectionAttemptID
	node.activeTargetAttemptPeerID = binding.targetPeerID
	node.directUpgradeBindings = map[peer.ID]directUpgradeAttemptBinding{
		target: binding,
	}
	node.mu.Unlock()

	done := make(chan struct{})
	go func() {
		(&mobileHolePunchTracer{node: node}).Trace(&holepunch.Event{
			Remote: target,
			Type:   holepunch.EndHolePunchEvtT,
			Evt:    &holepunch.EndHolePunchEvt{Success: true},
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("successful hole-punch trace self-deadlocked while scheduling relay convergence")
	}

	lockAvailable := make(chan struct{})
	go func() {
		node.mu.RLock()
		node.mu.RUnlock()
		close(lockAvailable)
	}()
	select {
	case <-lockAvailable:
	case <-time.After(time.Second):
		t.Fatal("node state lock remained blocked after successful hole-punch trace")
	}
}

func TestDirectUpgradeRetainsRelayWithoutServiceVerification(t *testing.T) {
	decision := decideDirectUpgradeRelayRetention(1, 1)

	if decision != retainRelayForServiceFallback {
		t.Fatalf("direct upgrade must preserve relay before HTTP verification, got %v", decision)
	}
}

func TestOldHostHolePunchTraceCannotConsumeNewHostAttempt(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	target := peer.ID("target-peer")
	oldHostToken := &hostLifecycleToken{}
	newHostToken := &hostLifecycleToken{}
	binding := directUpgradeAttemptBinding{
		hostInstanceID:      "host-b",
		connectionAttemptID: "attempt-b",
		targetPeerID:        target.String(),
	}
	handler := &pathEventCaptureHandler{messages: make(chan string, 1)}
	node.SetMessageHandler(handler)
	node.mu.Lock()
	node.hostLifecycleToken = newHostToken
	node.hostInstanceID = binding.hostInstanceID
	node.activeTargetAttemptID = binding.connectionAttemptID
	node.activeTargetAttemptPeerID = binding.targetPeerID
	node.directUpgradeBindings = map[peer.ID]directUpgradeAttemptBinding{target: binding}
	node.mu.Unlock()

	(&mobileHolePunchTracer{node: node, hostLifecycleToken: oldHostToken}).Trace(&holepunch.Event{
		Remote: target,
		Type:   holepunch.EndHolePunchEvtT,
		Evt:    &holepunch.EndHolePunchEvt{Success: true},
	})

	node.mu.RLock()
	_, bindingPreserved := node.directUpgradeBindings[target]
	lastSuccess := node.lastHolePunchSuccess
	node.mu.RUnlock()
	if !bindingPreserved {
		t.Fatal("old host tracer consumed the new host direct-upgrade binding")
	}
	if lastSuccess {
		t.Fatal("old host tracer updated the new host hole-punch observation")
	}
	select {
	case message := <-handler.messages:
		t.Fatalf("old host tracer emitted a new-host path event: %s", message)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestV1CancelledPathEventKeepsExplicitAttemptAfterNewAttemptStarts(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	handler := &pathEventCaptureHandler{messages: make(chan string, 1)}
	node.SetMessageHandler(handler)
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = "target-b"
	terminal := node.emitTransportStateForAttemptLocked(
		"target-a",
		"cancelled",
		"none",
		"",
		"connect_cancelled",
		"attempt-a",
	)
	node.mu.Unlock()
	if terminal == nil {
		t.Fatal("cancelled event did not return a terminal handoff")
	}
	node.enqueueTransportState(terminal.handler, terminal.event)

	select {
	case message := <-handler.messages:
		var event PathEvent
		if err := json.Unmarshal([]byte(message), &event); err != nil {
			t.Fatalf("unmarshal v1 path event: %v", err)
		}
		if event.SchemaVersion != 1 || event.Kind != "attempt_cancelled" || !event.Terminal {
			t.Fatalf("v1 cancelled event = %+v, want terminal cancellation", event)
		}
		if event.ConnectionAttemptID != "attempt-a" || event.TargetPeerID != "target-a" {
			t.Fatalf("v1 cancelled event = %+v, want explicit attempt-a target-a", event)
		}
		if event.Issue != "none" || event.IssueDetail != "" {
			t.Fatalf("v1 cancelled event issue = %q detail = %q, want none with empty detail", event.Issue, event.IssueDetail)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for v1 cancelled path event")
	}
}

func TestV1TerminalHandoffDoesNotEnqueueWhileStateLockIsHeld(t *testing.T) {
	node := &MobileNode{
		pathEventQueue: make(chan queuedPathEvent, 1),
	}
	handler := &pathEventCaptureHandler{messages: make(chan string, 1)}
	node.pathEventQueue <- queuedPathEvent{}

	node.mu.Lock()
	node.msgHandler = handler
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = "target-a"
	terminal := node.emitTransportStateForAttemptLocked(
		"target-a",
		"cancelled",
		"none",
		"attempt_cancelled",
		"connect_cancelled",
		"attempt-a",
	)
	node.mu.Unlock()

	if terminal == nil {
		t.Fatal("cancelled event did not return a terminal handoff")
	}
	if got := len(node.pathEventQueue); got != 1 {
		t.Fatalf("queue length while state lock was held = %d, want existing item only", got)
	}
	<-node.pathEventQueue
	node.enqueueTransportState(terminal.handler, terminal.event)
	queued := <-node.pathEventQueue
	if !queued.event.Terminal || queued.event.ConnectionAttemptID != "attempt-a" {
		t.Fatalf("terminal handoff = %+v, want attempt-a terminal", queued.event)
	}
}

func TestV1ConnectFailureHandoffCannotBeDroppedByFullQueue(t *testing.T) {
	node := &MobileNode{pathEventQueue: make(chan queuedPathEvent, 1)}
	handler := &pathEventCaptureHandler{messages: make(chan string, 1)}
	node.pathEventQueue <- queuedPathEvent{}

	node.mu.Lock()
	node.msgHandler = handler
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = "target-a"
	handoff := node.emitTransportStateForAttemptLocked(
		"target-a",
		"disconnected",
		"transport_unavailable",
		"relay dial failed",
		"connect_failed",
		"attempt-a",
	)
	node.mu.Unlock()

	if handoff == nil {
		t.Fatal("v1 connect failure did not return a reliable handoff")
	}
	if handoff.event.Terminal {
		t.Fatal("connect failure changed the cross-layer terminal contract")
	}
	if got := len(node.pathEventQueue); got != 1 {
		t.Fatalf("queue length while state lock was held = %d, want existing item only", got)
	}
	<-node.pathEventQueue
	node.enqueueTransportState(handoff.handler, handoff.event)
	queued := <-node.pathEventQueue
	if queued.event.Trigger != "connect_failed" || queued.event.ConnectionAttemptID != "attempt-a" {
		t.Fatalf("connect failure handoff = %+v, want attempt-a connect_failed", queued.event)
	}
}

func TestReliableConnectFailureBackpressureDoesNotHoldConnectionLock(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	targetHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	node := &MobileNode{
		ctx:            ctx,
		cancel:         cancel,
		h:              h,
		pathEventEpoch: 1,
		pathEventQueue: make(chan queuedPathEvent, 1),
	}
	node.pathEventQueue <- queuedPathEvent{}
	node.SetMessageHandler(&pathEventCaptureHandler{messages: make(chan string, 1)})
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = targetHost.ID().String()
	node.mu.Unlock()

	connectDone := make(chan error, 1)
	go func() {
		_, err := node.doConnectWithAttempt(
			"/ip4/127.0.0.1/tcp/1",
			targetHost.ID().String(),
			false,
			ctx,
			"attempt-a",
			1,
		)
		connectDone <- err
	}()
	deadline := time.Now().Add(time.Second)
	for node.pathEventSequence.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if node.pathEventSequence.Load() < 2 {
		<-node.pathEventQueue
		<-connectDone
		t.Fatal("connect failure did not reach reliable event handoff")
	}

	lockAcquired := make(chan struct{})
	go func() {
		node.connectMu.Lock()
		close(lockAcquired)
		node.connectMu.Unlock()
	}()

	select {
	case <-lockAcquired:
	case <-time.After(250 * time.Millisecond):
		<-node.pathEventQueue
		<-connectDone
		t.Fatal("reliable connect failure held connectMu while waiting for event queue capacity")
	}

	<-node.pathEventQueue
	select {
	case err := <-connectDone:
		if err == nil {
			t.Fatal("invalid relay address unexpectedly connected")
		}
	case <-time.After(time.Second):
		t.Fatal("connect failure did not finish after reliable queue capacity became available")
	}
}

func TestV1PathEventSerializesFalseTerminalExplicitly(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	handler := &pathEventCaptureHandler{messages: make(chan string, 1)}
	node.SetMessageHandler(handler)
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = "target-a"
	node.emitTransportStateForAttemptLocked(
		"target-a",
		"connecting",
		"none",
		"",
		"connect_start",
		"attempt-a",
	)
	node.mu.Unlock()

	select {
	case message := <-handler.messages:
		var raw map[string]any
		if err := json.Unmarshal([]byte(message), &raw); err != nil {
			t.Fatalf("unmarshal v1 path event: %v", err)
		}
		terminal, exists := raw["terminal"]
		if !exists || terminal != false {
			t.Fatalf("serialized terminal = %#v (exists=%t), want explicit false", terminal, exists)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for v1 connecting path event")
	}
}

func TestCancelRelayAttemptV1OnlyCancelsTheMatchingTransaction(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	node.SetMessageHandler(&pathEventCaptureHandler{messages: make(chan string, 1)})

	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	hostID := node.hostInstanceID
	node.mu.Unlock()

	attemptCtx, internalAttemptID := node.beginRelayAttemptForTransaction(
		"attempt-a",
		"target-a",
		hostID,
	)
	defer node.finishRelayAttempt(internalAttemptID)

	mismatch := node.CancelRelayAttemptV1("attempt-b", "target-a", "test")
	if mismatch.Accepted || mismatch.Reason != "attempt_mismatch" {
		t.Fatalf("mismatched cancel acknowledgement = %+v, want attempt_mismatch", mismatch)
	}
	select {
	case <-attemptCtx.Done():
		t.Fatal("mismatched cancellation unexpectedly cancelled attempt-a")
	default:
	}

	ack := node.CancelRelayAttemptV1("attempt-a", "target-a", "test")
	if !ack.Accepted || ack.ConnectionAttemptID != "attempt-a" || ack.HostInstanceID != hostID {
		t.Fatalf("matching cancel acknowledgement = %+v, want accepted attempt-a", ack)
	}
	select {
	case <-attemptCtx.Done():
		if err := attemptCtx.Err(); err != context.Canceled {
			t.Fatalf("attempt context error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(time.Second):
		t.Fatal("matching cancellation did not cancel attempt-a")
	}
}

func TestCancelRelayAttemptV1ValidatesIdentityAndReturnsCurrentHost(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	hostID := node.hostInstanceID
	node.mu.Unlock()

	tests := []struct {
		name      string
		attemptID string
		targetID  string
		trigger   string
		want      string
	}{
		{name: "empty attempt", targetID: "target-a", trigger: "test", want: "invalid_arguments"},
		{name: "empty target", attemptID: "attempt-a", trigger: "test", want: "invalid_arguments"},
		{name: "empty trigger", attemptID: "attempt-a", targetID: "target-a", want: "invalid_arguments"},
		{name: "no active attempt", attemptID: "attempt-a", targetID: "target-a", trigger: "test", want: "not_active"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ack := node.CancelRelayAttemptV1(tt.attemptID, tt.targetID, tt.trigger)
			if ack.Accepted || ack.Reason != tt.want {
				t.Fatalf("cancel acknowledgement = %+v, want rejected %s", ack, tt.want)
			}
			if ack.HostInstanceID != hostID || ack.ConnectionAttemptID != strings.TrimSpace(tt.attemptID) {
				t.Fatalf("cancel acknowledgement identity = %+v, want host=%s attempt=%q", ack, hostID, strings.TrimSpace(tt.attemptID))
			}
		})
	}
}

func TestCancelRelayAttemptV1QueuesOneTerminalEventBeforeAcknowledging(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	node := &MobileNode{
		ctx:            ctx,
		cancel:         cancel,
		pathEventEpoch: 1,
		pathEventQueue: make(chan queuedPathEvent, 2),
	}
	defer cancel()

	node.SetMessageHandler(&pathEventCaptureHandler{messages: make(chan string, 1)})
	node.mu.Lock()
	node.resetTransportContractForNewHostLocked()
	hostID := node.hostInstanceID
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = "target-a"
	node.mu.Unlock()

	_, internalAttemptID := node.beginRelayAttemptForTransaction(
		"attempt-a",
		"target-a",
		hostID,
	)
	defer node.finishRelayAttempt(internalAttemptID)

	ack := node.CancelRelayAttemptV1("attempt-a", "target-a", "test_cancel")
	if !ack.Accepted || ack.ConnectionAttemptID != "attempt-a" || ack.HostInstanceID != hostID {
		t.Fatalf("cancel acknowledgement = %+v, want accepted attempt-a", ack)
	}

	select {
	case queued := <-node.pathEventQueue:
		event := queued.event
		if event.SchemaVersion != 1 || event.Kind != "attempt_cancelled" || !event.Terminal {
			t.Fatalf("cancellation event = %+v, want terminal v1 attempt_cancelled", event)
		}
		if event.HostInstanceID != hostID || event.ConnectionAttemptID != "attempt-a" || event.TargetPeerID != "target-a" {
			t.Fatalf("cancellation event identity = %+v, want host/attempt/target from cancelled transaction", event)
		}
		if event.Issue != "none" || event.IssueDetail != "" {
			t.Fatalf("cancellation event issue = %q detail = %q, want none with empty detail", event.Issue, event.IssueDetail)
		}
	case <-time.After(time.Second):
		t.Fatal("accepted cancellation did not queue a terminal event")
	}
	if node.claimRelayAttemptCancellationTerminal(internalAttemptID) {
		t.Fatal("dial goroutine could claim a second terminal for the same cancelled attempt")
	}

	select {
	case duplicate := <-node.pathEventQueue:
		t.Fatalf("cancelled transaction emitted a duplicate terminal event: %+v", duplicate.event)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestStartingNewRelayTransactionCancelsThePreviousTransaction(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	firstCtx, firstID := node.beginRelayAttemptForTransaction(
		"attempt-mobile",
		"target-a",
		"host-a",
	)
	defer node.finishRelayAttempt(firstID)

	secondCtx, secondID := node.beginRelayAttemptForTransaction(
		"attempt-wifi",
		"target-a",
		"host-a",
	)
	defer node.finishRelayAttempt(secondID)

	select {
	case <-firstCtx.Done():
		if err := firstCtx.Err(); err != context.Canceled {
			t.Fatalf("first transaction context error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(time.Second):
		t.Fatal("starting attempt-wifi did not cancel attempt-mobile")
	}
	select {
	case <-secondCtx.Done():
		t.Fatal("new transaction was unexpectedly cancelled")
	default:
	}
}

func TestTransportSnapshotV1ReconcilesOnlyTheActiveAttempt(t *testing.T) {
	node := NewMobileNode()
	defer node.Stop()

	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	node.mu.Lock()
	node.activeTargetAttemptID = "attempt-active"
	node.activeTargetAttemptPeerID = "target-active"
	node.lastPathEventStatus = "connected"
	node.mu.Unlock()
	node.pathEventSequence.Store(41)

	accepted := node.GetTransportSnapshotV1("attempt-active", "target-active", "test")
	if accepted == nil || !accepted.Accepted || accepted.Reason != "accepted" || accepted.SnapshotJSON == "" {
		t.Fatalf("accepted snapshot response = %+v, want snapshot for active attempt", accepted)
	}
	var snapshot PathEvent
	if err := json.Unmarshal([]byte(accepted.SnapshotJSON), &snapshot); err != nil {
		t.Fatalf("unmarshal snapshot = %v", err)
	}
	if snapshot.Kind != "transport_snapshot" || snapshot.RequestedAttemptID != "attempt-active" || snapshot.ConnectionAttemptID != "attempt-active" {
		t.Fatalf("snapshot = %+v, want matching v1 attempt IDs", snapshot)
	}
	if snapshot.EventSequence != 41 || node.pathEventSequence.Load() != 41 {
		t.Fatalf("snapshot sequence = %d, host sequence = %d; snapshot must not consume the live event sequence", snapshot.EventSequence, node.pathEventSequence.Load())
	}
	repeated := node.GetTransportSnapshotV1("attempt-active", "target-active", "test_repeat")
	var repeatedSnapshot PathEvent
	if repeated == nil || !repeated.Accepted || json.Unmarshal([]byte(repeated.SnapshotJSON), &repeatedSnapshot) != nil {
		t.Fatalf("repeated snapshot response = %+v, want accepted snapshot", repeated)
	}
	if repeatedSnapshot.EventSequence != 41 || node.pathEventSequence.Load() != 41 {
		t.Fatalf("repeated snapshot sequence = %d, host sequence = %d; want stable watermark 41", repeatedSnapshot.EventSequence, node.pathEventSequence.Load())
	}
	if snapshot.NetworkStatus != "disconnected" || snapshot.Connected || snapshot.PrimaryPath != "disconnected" || snapshot.PathTruth != "none" || snapshot.AvailablePathMask != 0 {
		t.Fatalf("snapshot = %+v, stale connected status must not override the current disconnected path truth", snapshot)
	}

	mismatch := node.GetTransportSnapshotV1("attempt-stale", "target-active", "test")
	if mismatch == nil || mismatch.Accepted || mismatch.Reason != "attempt_mismatch" || mismatch.SnapshotJSON != "" {
		t.Fatalf("mismatched snapshot response = %+v, want rejected response without snapshot", mismatch)
	}
}

func TestSnapshotNetworkStatusFollowsCurrentPathTruth(t *testing.T) {
	tests := []struct {
		name            string
		primaryPath     string
		lastEventStatus string
		want            string
	}{
		{name: "stale connected without path", primaryPath: "disconnected", lastEventStatus: "connected", want: "disconnected"},
		{name: "connecting without path", primaryPath: "disconnected", lastEventStatus: "connecting", want: "connecting"},
		{name: "reconnecting without path", primaryPath: "", lastEventStatus: "reconnecting", want: "reconnecting"},
		{name: "relay overrides stale disconnected", primaryPath: "relay", lastEventStatus: "disconnected", want: "connected"},
		{name: "direct overrides stale cancelled", primaryPath: "direct_holepunch", lastEventStatus: "cancelled", want: "connected"},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if got := snapshotNetworkStatus(testCase.primaryPath, testCase.lastEventStatus); got != testCase.want {
				t.Fatalf("snapshotNetworkStatus(%q, %q) = %q, want %q", testCase.primaryPath, testCase.lastEventStatus, got, testCase.want)
			}
		})
	}
}

func TestHasUsableTargetConnectionRequiresAnActualTargetConn(t *testing.T) {
	tests := []struct {
		name          string
		connectedness network.Connectedness
		connCount     int
		want          bool
	}{
		{name: "connected target", connectedness: network.Connected, connCount: 1, want: true},
		{name: "limited relay target", connectedness: network.Limited, connCount: 1, want: true},
		{name: "limited without target conn", connectedness: network.Limited, connCount: 0, want: false},
		{name: "disconnected with stale count", connectedness: network.NotConnected, connCount: 1, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := hasUsableTargetConnection(tt.connectedness, tt.connCount); got != tt.want {
				t.Fatalf("hasUsableTargetConnection(%s, %d) = %t, want %t", tt.connectedness, tt.connCount, got, tt.want)
			}
		})
	}
}

func TestRelayReconnectKeepsTheSameTargetUntilAReplacementIsNeeded(t *testing.T) {
	existing := peer.ID("target-a")
	replacement := peer.ID("target-b")

	if shouldReplaceTargetForRelay(existing, existing) {
		t.Fatal("same target relay reconnect must preserve the existing connection")
	}
	if !shouldReplaceTargetForRelay(existing, replacement) {
		t.Fatal("different target relay reconnect must replace the existing connection")
	}
	if shouldReplaceTargetForRelay("", replacement) {
		t.Fatal("empty existing target must not require replacement")
	}
}

func TestForcedNetworkTransactionPreservesUsableRelay(t *testing.T) {
	tests := []struct {
		name          string
		connectedness network.Connectedness
		wantReconnect bool
	}{
		{name: "connected relay", connectedness: network.Connected, wantReconnect: false},
		{name: "limited relay", connectedness: network.Limited, wantReconnect: false},
		{name: "disconnected relay", connectedness: network.NotConnected, wantReconnect: true},
		{name: "recently failed relay", connectedness: network.CannotConnect, wantReconnect: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldReconnectRelayForForcedTransaction(tt.connectedness); got != tt.wantReconnect {
				t.Fatalf("shouldReconnectRelayForForcedTransaction(%s) = %t, want %t", tt.connectedness, got, tt.wantReconnect)
			}
		})
	}
}

func TestShouldCloseTargetConnForNetworkTransitionPreservesCircuitPath(t *testing.T) {
	tests := []struct {
		name       string
		remoteAddr string
		wantClose  bool
	}{
		{
			name:       "stale tcp direct path",
			remoteAddr: "/ip4/183.228.56.186/tcp/21106",
			wantClose:  true,
		},
		{
			name:       "stale quic direct path",
			remoteAddr: "/ip4/183.228.56.186/udp/21106/quic-v1",
			wantClose:  true,
		},
		{
			name:       "healthy relay target path",
			remoteAddr: "/ip4/8.138.0.243/tcp/31003/p2p-circuit",
			wantClose:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			remoteAddr := multiaddr.StringCast(tt.remoteAddr)
			if got := shouldCloseTargetConnForNetworkTransition(remoteAddr); got != tt.wantClose {
				t.Fatalf("shouldCloseTargetConnForNetworkTransition(%s) = %t, want %t", remoteAddr, got, tt.wantClose)
			}
		})
	}
}

func TestShouldReconnectRelayForForcedTransactionOnNetwork(t *testing.T) {
	tests := []struct {
		name           string
		connectedness  network.Connectedness
		currentLocalIP string
		connLocalAddrs []string
		wantReconnect  bool
	}{
		{
			name:           "old mobile relay is stale after wifi takeover",
			connectedness:  network.Connected,
			currentLocalIP: "192.168.0.133",
			connLocalAddrs: []string{"/ip4/10.131.85.157/tcp/54371"},
			wantReconnect:  true,
		},
		{
			name:           "relay bound to current wifi remains reusable",
			connectedness:  network.Connected,
			currentLocalIP: "192.168.0.133",
			connLocalAddrs: []string{"/ip4/192.168.0.133/tcp/54371"},
			wantReconnect:  false,
		},
		{
			name:           "unknown current address is not proof of a reusable relay",
			connectedness:  network.Connected,
			currentLocalIP: "",
			connLocalAddrs: []string{"/ip4/10.131.85.157/tcp/54371"},
			wantReconnect:  true,
		},
		{
			name:           "not connected always reconnects",
			connectedness:  network.NotConnected,
			currentLocalIP: "192.168.0.133",
			connLocalAddrs: []string{"/ip4/192.168.0.133/tcp/54371"},
			wantReconnect:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			localAddrs := make([]multiaddr.Multiaddr, 0, len(tt.connLocalAddrs))
			for _, raw := range tt.connLocalAddrs {
				localAddrs = append(localAddrs, multiaddr.StringCast(raw))
			}
			if got := shouldReconnectRelayForForcedTransactionOnNetwork(
				tt.connectedness,
				tt.currentLocalIP,
				localAddrs,
			); got != tt.wantReconnect {
				t.Fatalf("shouldReconnect=%v, want %v", got, tt.wantReconnect)
			}
		})
	}
}

func TestCloseStaleDirectTargetConnsOnHostClosesActualDirectConnection(t *testing.T) {
	targetHost, err := libp2p.New()
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	clientHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()

	if err := clientHost.Connect(context.Background(), peer.AddrInfo{
		ID:    targetHost.ID(),
		Addrs: targetHost.Addrs(),
	}); err != nil {
		t.Fatalf("connect direct target: %v", err)
	}
	if conns := clientHost.Network().ConnsToPeer(targetHost.ID()); len(conns) == 0 {
		t.Fatal("direct target connection was not established")
	}

	closedDirect, preservedRelay := closeStaleDirectTargetConnsOnHost(
		clientHost,
		targetHost.ID(),
		"test",
	)
	if closedDirect == 0 || preservedRelay != 0 {
		t.Fatalf(
			"selective cleanup = closedDirect:%d preservedRelay:%d, want a closed direct path only",
			closedDirect,
			preservedRelay,
		)
	}
	if !waitForPeerDisconnectedOnHost(clientHost, targetHost.ID(), "test", time.Second) {
		t.Fatal("direct target connection remained after network-generation cleanup")
	}
}

func TestClassifyHolePunchProtocolErrorRedactsTransportDetails(t *testing.T) {
	tests := []struct {
		name string
		err  string
		want string
	}{
		{
			name: "missing public address",
			err:  "rejecting hole punch request, as we don't have any public addresses",
			want: "no_public_address",
		},
		{
			name: "non relay stream includes address",
			err:  "received hole punch stream: /ip4/192.168.0.133/tcp/45562",
			want: "non_relay_stream",
		},
		{
			name: "resource rejection",
			err:  "error attaching stream to holepunch service: resource limit exceeded",
			want: "resource_rejected",
		},
		{
			name: "missing observed address",
			err:  "expected CONNECT message to contain at least one address",
			want: "missing_observed_address",
		},
		{
			name: "unexpected connect",
			err:  "expected CONNECT message from initiator but got 2",
			want: "unexpected_connect",
		},
		{
			name: "read failure",
			err:  "failed to read message from initiator: stream reset",
			want: "protocol_read_failed",
		},
		{
			name: "unknown",
			err:  "some future implementation detail",
			want: "unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyHolePunchProtocolError(tt.err); got != tt.want {
				t.Fatalf("classifyHolePunchProtocolError(%q) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}

func TestSummarizeHolePunchCandidateAddrsIsStableAndRedacted(t *testing.T) {
	addrs := []string{
		"/ip4/183.228.56.186/tcp/14271",
		"/ip6/2001:db8::1/udp/48166/quic-v1",
	}

	first := summarizeHolePunchCandidateAddrs(addrs)
	second := summarizeHolePunchCandidateAddrs(addrs)
	if first != second {
		t.Fatalf("candidate summary is not stable: first=%q second=%q", first, second)
	}
	for _, want := range []string{"count=2", "ipv4=1", "ipv6=1", "tcp=1", "quic=1", "ids=["} {
		if !strings.Contains(first, want) {
			t.Fatalf("candidate summary %q does not contain %q", first, want)
		}
	}
	for _, secret := range []string{"183.228.56.186", "14271", "2001:db8::1", "48166"} {
		if strings.Contains(first, secret) {
			t.Fatalf("candidate summary leaked address material %q: %q", secret, first)
		}
	}
}

func TestClassifyHolePunchEndErrorRedactsTransportDetails(t *testing.T) {
	tests := []struct {
		name string
		err  string
		want string
	}{
		{name: "none", err: "", want: "none"},
		{name: "timeout", err: "dial tcp 183.228.56.186:14271: i/o timeout", want: "timeout"},
		{name: "stream reset", err: "stream reset by remote /ip4/192.168.0.133/tcp/48166", want: "stream_reset"},
		{name: "cancelled", err: "context canceled", want: "cancelled"},
		{name: "no route", err: "network is unreachable", want: "no_route"},
		{name: "unknown", err: "future transport detail 10.0.0.1:1234", want: "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyHolePunchEndError(tt.err); got != tt.want {
				t.Fatalf("classifyHolePunchEndError(%q) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}

func TestDeriveTargetPathSnapshotUsesActualConnectionPriorityAndMask(t *testing.T) {
	addr := func(value string) multiaddr.Multiaddr {
		return multiaddr.StringCast(value)
	}
	tests := []struct {
		name       string
		remotes    []multiaddr.Multiaddr
		wantPath   string
		wantMask   int
		wantRemote string
	}{
		{
			name:     "relay only",
			remotes:  []multiaddr.Multiaddr{addr("/ip4/203.0.113.10/tcp/4001/p2p-circuit")},
			wantPath: "relay", wantMask: 4,
			wantRemote: "/ip4/203.0.113.10/tcp/4001/p2p-circuit",
		},
		{
			name: "public direct outranks relay",
			remotes: []multiaddr.Multiaddr{
				addr("/ip4/203.0.113.10/tcp/4001/p2p-circuit"),
				addr("/ip4/198.51.100.20/udp/4001/quic-v1"),
			},
			wantPath: "direct_public", wantMask: 6,
			wantRemote: "/ip4/198.51.100.20/udp/4001/quic-v1",
		},
		{
			name: "lan outranks every path but retains all capabilities",
			remotes: []multiaddr.Multiaddr{
				addr("/ip4/203.0.113.10/tcp/4001/p2p-circuit"),
				addr("/ip4/198.51.100.20/udp/4001/quic-v1"),
				addr("/ip4/192.168.0.203/tcp/4001"),
			},
			wantPath: "direct_lan", wantMask: 7,
			wantRemote: "/ip4/192.168.0.203/tcp/4001",
		},
		{name: "no target connection", wantPath: "disconnected", wantMask: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := deriveTargetPathSnapshot(tt.remotes)
			if got.primaryPath != tt.wantPath || got.availablePathMask != tt.wantMask || got.remoteAddr != tt.wantRemote {
				t.Fatalf("deriveTargetPathSnapshot() = %+v, want path=%s mask=%d remote=%s", got, tt.wantPath, tt.wantMask, tt.wantRemote)
			}
		})
	}
}

func TestPrimaryPathForDirectSourceRequiresConfirmedHolePunch(t *testing.T) {
	tests := []struct {
		source string
		want   string
	}{
		{source: "holepunch", want: "direct_holepunch"},
		{source: "direct_dial", want: "direct_public"},
		{source: "unknown", want: "direct_public"},
		{source: "", want: "direct_public"},
	}

	for _, tt := range tests {
		t.Run(tt.source, func(t *testing.T) {
			if got := primaryPathForDirectSource(tt.source); got != tt.want {
				t.Fatalf("primaryPathForDirectSource(%q) = %q, want %q", tt.source, got, tt.want)
			}
		})
	}
}

func TestProxyResponseHeaderTimeoutBoundsOnlyConnectionProbe(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		want   time.Duration
	}{
		{
			name:   "controlled checkSuper probe",
			method: "POST",
			path:   "/login/checkSuper",
			want:   proxyControlProbeResponseHeaderTimeout,
		},
		{
			name:   "business request keeps long deadline",
			method: "GET",
			path:   "/users/getFollows",
			want:   proxyDefaultResponseHeaderTimeout,
		},
		{
			name:   "same path with another method is not a probe",
			method: "GET",
			path:   "/login/checkSuper",
			want:   proxyDefaultResponseHeaderTimeout,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := proxyResponseHeaderTimeout(tt.method, tt.path); got != tt.want {
				t.Fatalf("proxyResponseHeaderTimeout(%q, %q) = %s, want %s", tt.method, tt.path, got, tt.want)
			}
		})
	}
}

func TestProxyResponseHeaderRecoveryOnlyReplaysSafeRequests(t *testing.T) {
	tests := []struct {
		name          string
		method        string
		path          string
		contentLength int64
		err           error
		want          bool
	}{
		{name: "GET after stream reset", method: http.MethodGet, path: "/users/getFollows", contentLength: 0, err: errors.New("stream reset by remote"), want: true},
		{name: "HEAD after EOF", method: http.MethodHead, path: "/health", contentLength: 0, err: io.EOF, want: true},
		{name: "GET after timeout", method: http.MethodGet, path: "/health", contentLength: 0, err: context.DeadlineExceeded, want: true},
		{name: "controlled checkSuper probe is replayable", method: http.MethodPost, path: "/login/checkSuper", contentLength: 0, err: io.EOF, want: true},
		{name: "business POST may already have executed", method: http.MethodPost, path: "/users/update", contentLength: 0, err: io.EOF, want: false},
		{name: "checkSuper with body is not replayable", method: http.MethodPost, path: "/login/checkSuper", contentLength: 8, err: io.EOF, want: false},
		{name: "GET with body is not replayable", method: http.MethodGet, path: "/health", contentLength: 8, err: io.EOF, want: false},
		{name: "malformed response is not transport recovery", method: http.MethodGet, path: "/health", contentLength: 0, err: errors.New("malformed HTTP response"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldRecoverProxyResponseHeader(tt.method, tt.path, tt.contentLength, tt.err); got != tt.want {
				t.Fatalf("shouldRecoverProxyResponseHeader(%q, %q, %d, %v) = %t, want %t", tt.method, tt.path, tt.contentLength, tt.err, got, tt.want)
			}
		})
	}
}

func TestCopyProxyResponseHeadersDropsHopByHopHeaders(t *testing.T) {
	source := http.Header{
		"Content-Type":      {"application/json"},
		"Set-Cookie":        {"a=1", "b=2"},
		"X-End-To-End":      {"keep"},
		"Connection":        {"X-Transient, Keep-Alive"},
		"X-Transient":       {"drop"},
		"Keep-Alive":        {"timeout=5"},
		"Transfer-Encoding": {"chunked"},
	}
	destination := make(http.Header)

	copyProxyResponseHeaders(destination, source)

	if got := destination.Values("Set-Cookie"); len(got) != 2 || got[0] != "a=1" || got[1] != "b=2" {
		t.Fatalf("Set-Cookie = %v, want both end-to-end values", got)
	}
	if got := destination.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if got := destination.Get("X-End-To-End"); got != "keep" {
		t.Fatalf("X-End-To-End = %q, want keep", got)
	}
	for _, name := range []string{"Connection", "X-Transient", "Keep-Alive", "Transfer-Encoding"} {
		if got := destination.Values(name); len(got) != 0 {
			t.Fatalf("%s = %v, want hop-by-hop header removed", name, got)
		}
	}
}

func TestStopProxyDoesNotHoldStateLockWhileWaitingForRequestDrain(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	baseListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	listener := &closeSignalListener{Listener: baseListener, closed: make(chan struct{})}
	requestStarted := make(chan struct{})
	releaseRequest := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		<-releaseRequest
		w.WriteHeader(http.StatusOK)
	})}
	node.proxySrv = server
	go func() { _ = server.Serve(listener) }()

	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		_, _ = http.Get("http://" + listener.Addr().String())
	}()
	select {
	case <-requestStarted:
	case <-time.After(time.Second):
		t.Fatal("proxy request did not start")
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- node.StopProxy() }()
	select {
	case <-listener.closed:
		// Shutdown has started and is now waiting for the active request.
	case <-time.After(time.Second):
		close(releaseRequest)
		<-stopDone
		<-requestDone
		t.Fatal("StopProxy did not begin HTTP shutdown")
	}

	stateReadDone := make(chan struct{})
	go func() {
		node.mu.RLock()
		node.mu.RUnlock()
		close(stateReadDone)
	}()
	select {
	case <-stateReadDone:
		// The request is still active, so this proves shutdown is outside n.mu.
	case <-time.After(250 * time.Millisecond):
		close(releaseRequest)
		<-stopDone
		<-requestDone
		t.Fatal("StopProxy held n.mu while waiting for an active proxy request")
	}

	close(releaseRequest)
	if err := <-stopDone; err != nil {
		t.Fatalf("StopProxy() error = %v", err)
	}
	<-requestDone
}

func TestStopProxyRetainsPublishedServerWhenDrainFailsAndCanResume(t *testing.T) {
	node := NewMobileNode()
	server := &http.Server{Handler: http.NotFoundHandler()}
	node.proxySrv = server
	node.proxyActualPort = 19888
	shutdownCalls := 0
	err := node.stopProxyServer(
		server,
		func(context.Context) error {
			shutdownCalls++
			if shutdownCalls == 1 {
				return errors.New("injected drain timeout")
			}
			return nil
		},
	)
	if err == nil {
		t.Fatal("StopProxy() accepted incomplete handler drain")
	}
	node.mu.RLock()
	retainedServer := node.proxySrv
	retainedPort := node.proxyActualPort
	node.mu.RUnlock()
	if retainedServer != server || retainedPort != 19888 {
		t.Fatal("StopProxy() detached a proxy whose handlers did not drain")
	}
	if err := node.stopProxyServer(server, func(context.Context) error {
		shutdownCalls++
		return nil
	}); err != nil {
		t.Fatalf("StopProxy() retry failed: %v", err)
	}
	node.mu.RLock()
	retainedServer = node.proxySrv
	retainedPort = node.proxyActualPort
	node.mu.RUnlock()
	if retainedServer != nil || retainedPort != 0 || shutdownCalls != 2 {
		t.Fatalf("StopProxy() retry did not converge: server=%v port=%d calls=%d", retainedServer != nil, retainedPort, shutdownCalls)
	}
}

func TestStartProxyWithEphemeralPortPublishesTheActualBoundPort(t *testing.T) {
	node := NewMobileNode()
	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	defer node.Stop()

	port, err := node.StartProxy(0)
	if err != nil {
		t.Fatalf("StartProxy(0) error = %v", err)
	}
	if port <= 0 {
		t.Fatalf("StartProxy(0) port = %d, want actual ephemeral port", port)
	}
	node.mu.RLock()
	publishedPort := node.proxyActualPort
	node.mu.RUnlock()
	if publishedPort != port {
		t.Fatalf("proxyActualPort = %d, want returned port %d", publishedPort, port)
	}
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), time.Second)
	if err != nil {
		t.Fatalf("proxy did not listen on returned port %d: %v", port, err)
	}
	_ = conn.Close()
}

func TestStartProxyAfterHostStopDoesNotCreateOrphanListener(t *testing.T) {
	node := NewMobileNode()
	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	node.Stop()

	port, err := node.StartProxy(0)
	if err == nil {
		_ = node.StopProxy()
		t.Fatalf("StartProxy() after Stop returned port %d, want host-not-running error", port)
	}
	node.mu.RLock()
	server := node.proxySrv
	publishedPort := node.proxyActualPort
	node.mu.RUnlock()
	if server != nil || publishedPort != 0 {
		t.Fatalf("orphan proxy published after Stop: server=%v port=%d", server != nil, publishedPort)
	}
}

func TestStartProxyWaitsForHostLifecycleTransaction(t *testing.T) {
	node := NewMobileNode()
	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	defer node.Stop()

	node.lifecycleMu.Lock()
	type startResult struct {
		port int
		err  error
	}
	done := make(chan startResult, 1)
	go func() {
		port, err := node.StartProxy(0)
		done <- startResult{port: port, err: err}
	}()

	select {
	case result := <-done:
		node.lifecycleMu.Unlock()
		_ = node.StopProxy()
		t.Fatalf("StartProxy crossed lifecycle transaction: port=%d err=%v", result.port, result.err)
	case <-time.After(100 * time.Millisecond):
	}
	node.lifecycleMu.Unlock()

	select {
	case result := <-done:
		if result.err != nil || result.port <= 0 {
			t.Fatalf("StartProxy after lifecycle release = port %d, err %v", result.port, result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("StartProxy remained blocked after lifecycle transaction finished")
	}
}

func TestLocalProxyRoundTripsThroughRealLibp2pHost(t *testing.T) {
	targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	requestPath := make(chan string, 1)
	handlerErr := make(chan error, 1)
	targetHost.SetStreamHandler(protocol.ID("/wxb_http"), func(stream network.Stream) {
		defer stream.Close()
		request, err := http.ReadRequest(bufio.NewReader(stream))
		if err != nil {
			handlerErr <- fmt.Errorf("read proxy request: %w", err)
			return
		}
		defer request.Body.Close()
		if got := request.Header.Get("stream-protocol"); got != "" {
			handlerErr <- fmt.Errorf("stream-protocol leaked to target: %q", got)
			return
		}
		requestPath <- request.URL.Path
		responseBody := "target-ok"
		response := &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        http.Header{"X-Bridge-Test": {"ok"}},
			Body:          io.NopCloser(strings.NewReader(responseBody)),
			ContentLength: int64(len(responseBody)),
		}
		handlerErr <- response.Write(stream)
	})

	clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	node := NewMobileNode()
	node.mu.Lock()
	node.h = clientHost
	node.targetPeer = peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}
	node.resetTransportContractForNewHostLocked()
	node.mu.Unlock()
	clientHost.Peerstore().AddAddrs(targetHost.ID(), targetHost.Addrs(), peerstore.TempAddrTTL)
	defer node.Stop()

	proxyPort, err := node.StartProxy(0)
	if err != nil {
		t.Fatalf("StartProxy(0): %v", err)
	}
	request, err := http.NewRequest(http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/connection-probe", proxyPort), nil)
	if err != nil {
		t.Fatalf("new proxy request: %v", err)
	}
	request.Header.Set("stream-protocol", "/wxb_http")
	response, err := (&http.Client{Timeout: 5 * time.Second}).Do(request)
	if err != nil {
		t.Fatalf("local proxy request: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatalf("read local proxy response: %v", err)
	}
	if response.StatusCode != http.StatusOK || string(body) != "target-ok" {
		t.Fatalf("proxy response status=%d body=%q, want 200 target-ok", response.StatusCode, body)
	}
	if got := response.Header.Get("X-Bridge-Test"); got != "ok" {
		t.Fatalf("proxy response X-Bridge-Test=%q, want ok", got)
	}
	select {
	case got := <-requestPath:
		if got != "/connection-probe" {
			t.Fatalf("target path=%q, want /connection-probe", got)
		}
	case <-time.After(time.Second):
		t.Fatal("target did not receive the proxied request")
	}
	select {
	case err := <-handlerErr:
		if err != nil {
			t.Fatalf("target handler: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("target did not finish the proxied response")
	}
}

func TestStopDoesNotHoldStateLockWhileWaitingForProxyRequestDrain(t *testing.T) {
	node := NewMobileNode()

	baseListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	listener := &closeSignalListener{Listener: baseListener, closed: make(chan struct{})}
	requestStarted := make(chan struct{})
	releaseRequest := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		<-releaseRequest
		w.WriteHeader(http.StatusOK)
	})}
	node.proxySrv = server
	go func() { _ = server.Serve(listener) }()

	requestDone := make(chan struct{})
	go func() {
		defer close(requestDone)
		_, _ = http.Get("http://" + listener.Addr().String())
	}()
	select {
	case <-requestStarted:
	case <-time.After(time.Second):
		t.Fatal("proxy request did not start")
	}

	stopDone := make(chan struct{})
	go func() {
		node.Stop()
		close(stopDone)
	}()
	select {
	case <-listener.closed:
	case <-time.After(time.Second):
		close(releaseRequest)
		<-stopDone
		<-requestDone
		t.Fatal("Stop did not begin HTTP shutdown")
	}

	stateReadDone := make(chan struct{})
	go func() {
		node.mu.RLock()
		node.mu.RUnlock()
		close(stateReadDone)
	}()
	select {
	case <-stateReadDone:
	case <-time.After(250 * time.Millisecond):
		close(releaseRequest)
		<-stopDone
		<-requestDone
		t.Fatal("Stop held n.mu while waiting for an active proxy request")
	}

	close(releaseRequest)
	<-stopDone
	<-requestDone
}

func TestLocalProxyRecoversOneSafeRequestAfterResponseHeaderReset(t *testing.T) {
	targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	var requestCount atomic.Int32
	handlerErr := make(chan error, 2)
	targetHost.SetStreamHandler(protocol.ID("/wxb_http"), func(stream network.Stream) {
		request, err := http.ReadRequest(bufio.NewReader(stream))
		if err != nil {
			handlerErr <- fmt.Errorf("read proxy request: %w", err)
			_ = stream.Reset()
			return
		}
		defer request.Body.Close()
		if requestCount.Add(1) == 1 {
			handlerErr <- stream.Reset()
			return
		}
		defer stream.Close()
		body := "recovered"
		response := &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Body:          io.NopCloser(strings.NewReader(body)),
			ContentLength: int64(len(body)),
		}
		handlerErr <- response.Write(stream)
	})

	clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	if err := clientHost.Connect(context.Background(), peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}); err != nil {
		_ = clientHost.Close()
		t.Fatalf("connect target: %v", err)
	}

	node := NewMobileNode()
	node.mu.Lock()
	node.h = clientHost
	node.targetPeer = peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}
	// The recovery code only requires a live relay snapshot. Reusing the already
	// connected test peer keeps this regression focused on response-header replay.
	node.relayPeer = peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}
	node.resetTransportContractForNewHostLocked()
	node.mu.Unlock()
	defer node.Stop()

	proxyPort, err := node.StartProxy(0)
	if err != nil {
		t.Fatalf("StartProxy(0): %v", err)
	}
	response, err := (&http.Client{Timeout: 5 * time.Second}).Get(
		fmt.Sprintf("http://127.0.0.1:%d/recover-after-reset", proxyPort),
	)
	if err != nil {
		t.Fatalf("local proxy recovery request: %v", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read recovered response: %v", err)
	}
	if response.StatusCode != http.StatusOK || string(body) != "recovered" {
		t.Fatalf("recovered response status=%d body=%q, want 200 recovered", response.StatusCode, body)
	}
	if got := requestCount.Load(); got != 2 {
		t.Fatalf("target request count = %d, want exactly 2", got)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-handlerErr:
			if err != nil {
				t.Fatalf("target handler error: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for target handler completion")
		}
	}
}

func TestLocalProxyFallsBackToRetainedRelayAfterDirectConnectionCloses(t *testing.T) {
	relayHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new relay host: %v", err)
	}
	defer relayHost.Close()
	relayService, err := circuitrelay.New(relayHost)
	if err != nil {
		t.Fatalf("start relay service: %v", err)
	}
	defer relayService.Close()

	targetHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.EnableRelay(),
		libp2p.ResourceManager(&network.NullResourceManager{}),
	)
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()
	clientHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.EnableRelay(),
		libp2p.ResourceManager(&network.NullResourceManager{}),
	)
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}

	relayInfo := peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()}
	if err := targetHost.Connect(context.Background(), relayInfo); err != nil {
		t.Fatalf("target connect relay: %v", err)
	}
	if err := clientHost.Connect(context.Background(), relayInfo); err != nil {
		t.Fatalf("client connect relay: %v", err)
	}
	if _, err := circuitclient.Reserve(context.Background(), targetHost, relayInfo); err != nil {
		t.Fatalf("target reserve relay: %v", err)
	}
	relayRoute := multiaddr.StringCast(
		"/p2p/" + relayHost.ID().String() + "/p2p-circuit/p2p/" + targetHost.ID().String(),
	)
	if err := clientHost.Connect(context.Background(), peer.AddrInfo{
		ID:    targetHost.ID(),
		Addrs: []multiaddr.Multiaddr{relayRoute},
	}); err != nil {
		t.Fatalf("client connect target through relay: %v", err)
	}
	directCtx := network.WithForceDirectDial(context.Background(), "proxy relay fallback regression")
	if err := clientHost.Connect(directCtx, peer.AddrInfo{
		ID:    targetHost.ID(),
		Addrs: targetHost.Addrs(),
	}); err != nil {
		t.Fatalf("client add direct target connection: %v", err)
	}

	assertTargetPathCounts := func(wantDirect, wantRelay int) {
		t.Helper()
		directCount := 0
		relayCount := 0
		for _, conn := range clientHost.Network().ConnsToPeer(targetHost.ID()) {
			if strings.Contains(conn.RemoteMultiaddr().String(), "p2p-circuit") {
				relayCount++
			} else {
				directCount++
			}
		}
		if directCount != wantDirect || relayCount != wantRelay {
			t.Fatalf("target path counts direct=%d relay=%d, want direct=%d relay=%d", directCount, relayCount, wantDirect, wantRelay)
		}
	}
	assertTargetPathCounts(1, 1)

	var resetDirectStreams atomic.Bool
	var directResetCount atomic.Int32
	targetHost.SetStreamHandler(protocol.ID("/wxb_http"), func(stream network.Stream) {
		if resetDirectStreams.Load() &&
			!strings.Contains(stream.Conn().RemoteMultiaddr().String(), "p2p-circuit") {
			directResetCount.Add(1)
			_ = stream.Reset()
			return
		}
		defer stream.Close()
		request, err := http.ReadRequest(bufio.NewReader(stream))
		if err != nil {
			_ = stream.Reset()
			return
		}
		defer request.Body.Close()
		body := "relay-fallback"
		_ = (&http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Body:          io.NopCloser(strings.NewReader(body)),
			ContentLength: int64(len(body)),
		}).Write(stream)
	})

	node := NewMobileNode()
	pathEvents := &pathEventCaptureHandler{messages: make(chan string, 2)}
	node.SetMessageHandler(pathEvents)
	node.mu.Lock()
	node.h = clientHost
	node.targetPeer = peer.AddrInfo{ID: targetHost.ID(), Addrs: []multiaddr.Multiaddr{relayRoute}}
	node.relayPeer = relayInfo
	node.resetTransportContractForNewHostLocked()
	binding := directUpgradeAttemptBinding{
		hostInstanceID:      node.hostInstanceID,
		connectionAttemptID: "attempt-direct-upgrade",
		targetPeerID:        targetHost.ID().String(),
	}
	node.activeTargetAttemptID = binding.connectionAttemptID
	node.activeTargetAttemptPeerID = binding.targetPeerID
	node.mu.Unlock()
	defer node.Stop()

	proxyPort, err := node.StartProxy(0)
	if err != nil {
		t.Fatalf("StartProxy(0): %v", err)
	}
	node.observeDirectUpgrade(targetHost.ID(), "test_direct_upgrade", binding)
	assertTargetPathCounts(1, 1)
	for _, conn := range clientHost.Network().ConnsToPeer(targetHost.ID()) {
		if !strings.Contains(conn.RemoteMultiaddr().String(), "p2p-circuit") {
			if err := conn.Close(); err != nil {
				t.Fatalf("close direct target connection: %v", err)
			}
		}
	}
	assertTargetPathCounts(0, 1)

	response, err := (&http.Client{Timeout: 5 * time.Second}).Get(
		fmt.Sprintf("http://127.0.0.1:%d/relay-fallback", proxyPort),
	)
	if err != nil {
		t.Fatalf("proxy request after direct close: %v", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read relay fallback response: %v", err)
	}
	if response.StatusCode != http.StatusOK || string(body) != "relay-fallback" {
		t.Fatalf("relay fallback response status=%d body=%q", response.StatusCode, body)
	}

	if err := clientHost.Connect(directCtx, peer.AddrInfo{
		ID:    targetHost.ID(),
		Addrs: targetHost.Addrs(),
	}); err != nil {
		t.Fatalf("restore direct target connection: %v", err)
	}
	assertTargetPathCounts(1, 1)
	resetDirectStreams.Store(true)
	response, err = (&http.Client{Timeout: 5 * time.Second}).Get(
		fmt.Sprintf("http://127.0.0.1:%d/half-open-direct-fallback", proxyPort),
	)
	if err != nil {
		t.Fatalf("proxy request after direct stream reset: %v", err)
	}
	body, err = io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatalf("read half-open direct fallback response: %v", err)
	}
	if response.StatusCode != http.StatusOK || string(body) != "relay-fallback" {
		t.Fatalf("half-open direct fallback status=%d body=%q", response.StatusCode, body)
	}
	if directResetCount.Load() == 0 {
		t.Fatal("half-open direct path was not exercised before relay fallback")
	}
	readRelayFallbackEvent := func() PathEvent {
		t.Helper()
		select {
		case message := <-pathEvents.messages:
			var event PathEvent
			if err := json.Unmarshal([]byte(message), &event); err != nil {
				t.Fatalf("decode relay fallback path event: %v", err)
			}
			if event.SchemaVersion != 1 ||
				event.ConnectionAttemptID != binding.connectionAttemptID ||
				event.PrimaryPath != "relay" ||
				event.PathTruth != "relay" ||
				event.NetworkStatus != "connected" ||
				event.Trigger != "proxy_direct_failed_relay_fallback" {
				t.Fatalf("unexpected relay fallback path event: %+v", event)
			}
			return event
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for relay fallback path event")
			return PathEvent{}
		}
	}
	firstFallbackEvent := readRelayFallbackEvent()

	if err := clientHost.Connect(directCtx, peer.AddrInfo{
		ID:    targetHost.ID(),
		Addrs: targetHost.Addrs(),
	}); err != nil {
		t.Fatalf("restore direct target connection for checkSuper: %v", err)
	}
	assertTargetPathCounts(1, 1)
	probeRequest, err := http.NewRequest(
		http.MethodPost,
		fmt.Sprintf("http://127.0.0.1:%d/login/checkSuper", proxyPort),
		http.NoBody,
	)
	if err != nil {
		t.Fatalf("new checkSuper request: %v", err)
	}
	probeResponse, err := (&http.Client{Timeout: 5 * time.Second}).Do(probeRequest)
	if err != nil {
		t.Fatalf("checkSuper after direct stream reset: %v", err)
	}
	probeBody, err := io.ReadAll(probeResponse.Body)
	_ = probeResponse.Body.Close()
	if err != nil {
		t.Fatalf("read checkSuper relay fallback response: %v", err)
	}
	if probeResponse.StatusCode != http.StatusOK || string(probeBody) != "relay-fallback" {
		t.Fatalf("checkSuper relay fallback status=%d body=%q", probeResponse.StatusCode, probeBody)
	}
	if directResetCount.Load() < 2 {
		t.Fatalf("checkSuper did not exercise the restored half-open direct path, resets=%d", directResetCount.Load())
	}
	secondFallbackEvent := readRelayFallbackEvent()
	if secondFallbackEvent.EventSequence <= firstFallbackEvent.EventSequence {
		t.Fatalf("relay fallback event sequence did not advance: first=%d second=%d", firstFallbackEvent.EventSequence, secondFallbackEvent.EventSequence)
	}
}

func TestDisconnectTargetDoesNotSelfDeadlockWhileDisconnectingSnapshot(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	target, err := peer.Decode("12D3KooWSW55axvM7DmXyT5UgksLo5VTnCMWLMPRsnQrrJN16uWt")
	if err != nil {
		t.Fatalf("decode target: %v", err)
	}
	node := NewMobileNode()
	defer node.cancel()
	node.h = h
	node.targetPeer = peer.AddrInfo{ID: target}

	done := make(chan error, 1)
	go func() { done <- node.DisconnectTarget() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("DisconnectTarget() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("DisconnectTarget self-deadlocked while holding n.mu")
	}
}

func TestRefreshListenAddrsRestoresWildcardListenersForRunningHost(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	port := findAvailablePortDual()
	if port == 0 {
		t.Fatal("findAvailablePortDual() = 0")
	}
	node := NewMobileNode()
	defer node.cancel()
	node.h = h
	node.tcpPort = port
	node.udpPort = port

	if err := node.RefreshListenAddrs(); err != nil {
		t.Fatalf("RefreshListenAddrs() error = %v", err)
	}
	if got := h.Network().ListenAddresses(); len(got) == 0 {
		t.Fatal("RefreshListenAddrs() did not restore any listener")
	}
}

func TestInvalidateInterfaceListenAddressCacheKeepsWildcardListeners(t *testing.T) {
	port := findAvailablePortDual()
	if port == 0 {
		t.Fatal("findAvailablePortDual() = 0")
	}
	h, err := libp2p.New(libp2p.ListenAddrs(buildWildcardListenerAddrs(port, port)...))
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()

	sw, ok := h.Network().(*swarm.Swarm)
	if !ok {
		t.Fatalf("host network type = %T, want *swarm.Swarm", h.Network())
	}
	if _, err := sw.InterfaceListenAddresses(); err != nil {
		t.Fatalf("prime interface listen address cache: %v", err)
	}
	if swarmInterfaceListenAddressCacheIsZero(sw) {
		t.Fatal("interface listen address cache was not primed")
	}

	before := h.Network().ListenAddresses()
	if len(before) == 0 {
		t.Fatal("host has no wildcard listeners before cache invalidation")
	}
	if !invalidateInterfaceListenAddressCache(h.Network()) {
		t.Fatal("invalidateInterfaceListenAddressCache() = false for libp2p swarm")
	}
	after := h.Network().ListenAddresses()
	added, removed := diffMultiaddrs(after, before)
	if len(added) != 0 || len(removed) != 0 {
		t.Fatalf(
			"cache invalidation changed listeners: before=%s after=%s",
			formatMultiaddrs(before),
			formatMultiaddrs(after),
		)
	}
	if !swarmInterfaceListenAddressCacheIsZero(sw) {
		t.Fatal("interface listen address cache remained valid after invalidation")
	}
}

func TestNetworkTransitionRebindsTCPListenerWithoutClosingExistingConnections(t *testing.T) {
	port := findAvailablePortDual()
	if port == 0 {
		t.Fatal("findAvailablePortDual() = 0")
	}
	h, err := libp2p.New(libp2p.ListenAddrs(buildWildcardListenerAddrs(port, port)...))
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new remote host: %v", err)
	}
	defer remote.Close()
	if err := h.Connect(context.Background(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}); err != nil {
		t.Fatalf("connect remote: %v", err)
	}

	var tcpClosed atomic.Int32
	var tcpOpened atomic.Int32
	notifiee := &network.NotifyBundle{
		ListenCloseF: func(_ network.Network, addr multiaddr.Multiaddr) {
			if _, err := addr.ValueForProtocol(multiaddr.P_TCP); err == nil {
				tcpClosed.Add(1)
			}
		},
		ListenF: func(_ network.Network, addr multiaddr.Multiaddr) {
			if _, err := addr.ValueForProtocol(multiaddr.P_TCP); err == nil {
				tcpOpened.Add(1)
			}
		},
	}
	h.Network().Notify(notifiee)
	defer h.Network().StopNotify(notifiee)
	hostID := h.ID()

	if err := refreshConcreteLANListenersForNetworkChange(h, port, port, "test_network_transition"); err != nil {
		t.Fatalf("refreshConcreteLANListenersForNetworkChange() error = %v", err)
	}
	if tcpClosed.Load() != 1 || tcpOpened.Load() != 1 {
		t.Fatalf("TCP listener lifecycle close=%d open=%d, want 1/1", tcpClosed.Load(), tcpOpened.Load())
	}
	if h.ID() != hostID {
		t.Fatalf("host ID changed: got %s want %s", h.ID(), hostID)
	}
	if got := h.Network().Connectedness(remote.ID()); got != network.Connected {
		t.Fatalf("existing connection after listener rebind = %s, want Connected", got)
	}
}

func swarmInterfaceListenAddressCacheIsZero(sw *swarm.Swarm) bool {
	listeners := reflect.ValueOf(sw).Elem().FieldByName("listeners")
	cacheEOL := listeners.FieldByName("cacheEOL")
	return cacheEOL.IsZero()
}

func TestRefreshListenAddrsResolvesLANIPAfterWildcardListenersAreReady(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	port := findAvailablePortDual()
	if port == 0 {
		t.Fatal("findAvailablePortDual() = 0")
	}

	previousLANIP := getCurrentLANIP()
	defer setCurrentLANIP(previousLANIP)
	setCurrentLANIP("192.168.10.20")

	resolverCalled := false
	resolveLANIP := func() string {
		resolverCalled = true
		if got := h.Network().ListenAddresses(); len(got) == 0 {
			t.Fatal("LAN IP was resolved before wildcard listeners were restored")
		}
		return "192.168.10.21"
	}

	if err := refreshListenAddrsOnly(
		h,
		port,
		port,
		"test_refresh_commit_order",
		"192.168.10.20",
		resolveLANIP,
	); err != nil {
		t.Fatalf("refreshListenAddrsOnly() error = %v", err)
	}
	if !resolverCalled {
		t.Fatal("LAN IP resolver was not called")
	}
	if got := getCurrentLANIP(); got != "192.168.10.21" {
		t.Fatalf("current LAN IP = %q, want completion-time address", got)
	}
}

func TestRefreshListenAddrsStopsBeforeLANPublishWhenListenerRefreshFails(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	resolverCalled := false
	wantErr := errors.New("listener baseline incomplete: tcp=false quic=false")

	err = refreshListenAddrsOnlyWith(
		h,
		12345,
		12345,
		"test_refresh_failure",
		"192.168.10.20",
		func() string {
			resolverCalled = true
			return "192.168.10.21"
		},
		func(host.Host, int, int, string) error { return wantErr },
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("refreshListenAddrsOnlyWith() error = %v, want %v", err, wantErr)
	}
	if resolverCalled {
		t.Fatal("LAN IP resolver ran after listener refresh failed")
	}
}

func TestBuildWildcardListenerAddrsAvoidsOverlappingIPBindings(t *testing.T) {
	addrs := buildWildcardListenerAddrs(31003, 31003)
	got := make(map[string]struct{}, len(addrs))
	for _, addr := range addrs {
		got[addr.String()] = struct{}{}
	}

	want := map[string]struct{}{
		"/ip4/0.0.0.0/tcp/31003":         {},
		"/ip4/0.0.0.0/udp/31003/quic-v1": {},
	}
	if len(got) != len(want) {
		t.Fatalf("listener addresses = %v, want %v", got, want)
	}
	for addr := range want {
		if _, ok := got[addr]; !ok {
			t.Fatalf("listener addresses = %v, missing %s", got, addr)
		}
	}
}

func TestEmitAdvertisedAddrUpdateSignsAndEmitsCurrentAddresses(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()

	before := []multiaddr.Multiaddr{
		multiaddr.StringCast("/ip4/192.168.0.133/tcp/45813"),
	}
	after := []multiaddr.Multiaddr{
		multiaddr.StringCast("/ip4/192.168.0.133/tcp/45562"),
	}
	sub, err := h.EventBus().Subscribe(new(event.EvtLocalAddressesUpdated))
	if err != nil {
		t.Fatalf("subscribe local address updates: %v", err)
	}
	defer sub.Close()

	if err := emitAdvertisedAddrUpdate(h, before, after); err != nil {
		t.Fatalf("emit advertised address update: %v", err)
	}

	select {
	case raw := <-sub.Out():
		evt, ok := raw.(event.EvtLocalAddressesUpdated)
		if !ok {
			t.Fatalf("event type = %T, want EvtLocalAddressesUpdated", raw)
		}
		if !evt.Diffs || len(evt.Current) != 1 || evt.Current[0].Address.String() != after[0].String() {
			t.Fatalf("event current = %+v, want %s", evt.Current, after[0])
		}
		if len(evt.Removed) != 1 || evt.Removed[0].Address.String() != before[0].String() {
			t.Fatalf("event removed = %+v, want %s", evt.Removed, before[0])
		}
		if evt.SignedPeerRecord == nil {
			t.Fatal("event signed peer record = nil")
		}
		recordValue, err := evt.SignedPeerRecord.Record()
		if err != nil {
			t.Fatalf("decode signed peer record: %v", err)
		}
		record, ok := recordValue.(*peer.PeerRecord)
		if !ok {
			t.Fatalf("signed record type = %T, want *peer.PeerRecord", recordValue)
		}
		if len(record.Addrs) != 1 || record.Addrs[0].String() != after[0].String() {
			t.Fatalf("signed record addrs = %v, want %s", record.Addrs, after[0])
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for local address update")
	}
}

func TestResetTargetPeerstoreToRelayRouteDropsPermanentStaleDirectAddresses(t *testing.T) {
	store, err := pstoremem.NewPeerstore()
	if err != nil {
		t.Fatalf("new peerstore: %v", err)
	}
	defer store.Close()

	target, err := peer.Decode("12D3KooWSW55axvM7DmXyT5UgksLo5VTnCMWLMPRsnQrrJN16uWt")
	if err != nil {
		t.Fatalf("decode target: %v", err)
	}
	staleDirect := []multiaddr.Multiaddr{
		multiaddr.StringCast("/ip4/192.168.0.133/tcp/45813"),
		multiaddr.StringCast("/ip4/106.89.27.119/tcp/54436"),
	}
	relayRoute := multiaddr.StringCast("/ip4/8.138.0.243/tcp/31003/p2p/QmNzongizPKm6yo1R6riwG4tVEsZmZD6hKriBvAMKHMHcs/p2p-circuit/p2p/12D3KooWSW55axvM7DmXyT5UgksLo5VTnCMWLMPRsnQrrJN16uWt")
	storedRelayRoute := relayRoute.Decapsulate(multiaddr.StringCast("/p2p/" + target.String()))
	store.AddAddrs(target, append(staleDirect, relayRoute), peerstore.PermanentAddrTTL)

	resetTargetPeerstoreToRelayRoute(store, target, []multiaddr.Multiaddr{relayRoute})
	if got := store.Addrs(target); len(got) != 1 || got[0].String() != storedRelayRoute.String() {
		t.Fatalf("target peerstore after reset = %v, want only %s", got, storedRelayRoute)
	}

	store.UpdateAddrs(target, peerstore.TempAddrTTL, 0)
	if got := store.Addrs(target); len(got) != 0 {
		t.Fatalf("relay route remained after temporary ttl removal: %v", got)
	}
}

func TestNetworkTransitionInvalidatesDirectUpgradeBindingWithoutDirectConnection(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()

	target, err := peer.Decode("12D3KooWSW55axvM7DmXyT5UgksLo5VTnCMWLMPRsnQrrJN16uWt")
	if err != nil {
		t.Fatalf("decode target: %v", err)
	}
	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = h
	node.targetPeer = peer.AddrInfo{ID: target}
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = target.String()
	node.directUpgradeBindings = make(map[peer.ID]directUpgradeAttemptBinding)
	node.directUpgradeBindings[target] = directUpgradeAttemptBinding{
		hostInstanceID:      node.hostInstanceID,
		connectionAttemptID: "attempt-a",
		targetPeerID:        target.String(),
	}
	node.mu.Unlock()

	ack, err := node.ReconnectToRelayV1(
		"",
		target.String(),
		"attempt-b",
		"test_generation_change",
	)
	if err != nil {
		t.Fatalf("forced v1 transaction: %v", err)
	}
	if ack == nil || !ack.Accepted {
		t.Fatalf("forced v1 acknowledgement = %+v, want accepted", ack)
	}
	node.mu.RLock()
	_, bindingExists := node.directUpgradeBindings[target]
	node.mu.RUnlock()
	if bindingExists {
		t.Fatal("old direct-upgrade binding survived a new network generation")
	}
}

func TestOlderAttemptCannotCommitTargetAfterNewAttemptAccepted(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	targetHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = h
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = targetHost.ID().String()
	node.mu.Unlock()

	err = node.commitTargetPeerForAttempt(
		h,
		targetHost.ID(),
		nil,
		"attempt-a",
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("stale target commit error = %v, want context.Canceled", err)
	}
	node.mu.RLock()
	committedTarget := node.targetPeer.ID
	node.mu.RUnlock()
	if committedTarget != "" {
		t.Fatalf("stale attempt committed target %s", committedTarget)
	}
}

func TestConnectTargetViaRelayRejectsSupersededInternalAttemptBeforeTargetMutation(t *testing.T) {
	clientHost, err := libp2p.New()
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()
	oldTarget, err := libp2p.New()
	if err != nil {
		t.Fatalf("new old target host: %v", err)
	}
	defer oldTarget.Close()
	newTarget, err := libp2p.New()
	if err != nil {
		t.Fatalf("new replacement target host: %v", err)
	}
	defer newTarget.Close()
	relayHost, err := libp2p.New()
	if err != nil {
		t.Fatalf("new relay host: %v", err)
	}
	defer relayHost.Close()
	if err := clientHost.Connect(context.Background(), peer.AddrInfo{ID: oldTarget.ID(), Addrs: oldTarget.Addrs()}); err != nil {
		t.Fatalf("connect old target: %v", err)
	}

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = clientHost
	node.targetPeer = peer.AddrInfo{ID: oldTarget.ID(), Addrs: oldTarget.Addrs()}
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-a"
	node.activeTargetAttemptPeerID = newTarget.ID().String()
	node.mu.Unlock()

	_, oldInternalID := node.beginRelayAttemptForTransaction("attempt-a", newTarget.ID().String(), node.hostInstanceID)
	_, currentInternalID := node.beginRelayAttemptForTransaction("attempt-b", newTarget.ID().String(), node.hostInstanceID)
	defer node.finishRelayAttempt(currentInternalID)

	err = node.connectTargetViaRelay(
		context.Background(),
		clientHost,
		"test",
		peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()},
		newTarget.ID(),
		false,
		"attempt-a",
		oldInternalID,
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("superseded target mutation error = %v, want context.Canceled", err)
	}
	if got := clientHost.Network().Connectedness(oldTarget.ID()); got != network.Connected {
		t.Fatalf("superseded attempt changed old target connectedness to %s", got)
	}
	if got := clientHost.Network().ConnsToPeer(oldTarget.ID()); len(got) == 0 {
		t.Fatal("superseded attempt closed the old target connection")
	}
}

func TestConnectTargetViaRelayLegacyAttemptDoesNotRequireV1UpgradeAttribution(t *testing.T) {
	clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()
	targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()
	relayHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new relay host: %v", err)
	}
	defer relayHost.Close()
	if err := clientHost.Connect(context.Background(), peer.AddrInfo{
		ID: targetHost.ID(), Addrs: targetHost.Addrs(),
	}); err != nil {
		t.Fatalf("connect existing target: %v", err)
	}

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = clientHost
	node.resetTransportContractForNewHostLocked()
	node.mu.Unlock()
	attemptCtx, internalAttemptID := node.beginRelayAttempt()
	defer node.finishRelayAttempt(internalAttemptID)

	err = node.connectTargetViaRelay(
		attemptCtx,
		clientHost,
		"legacy-test",
		peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()},
		targetHost.ID(),
		false,
		"",
		internalAttemptID,
	)
	if err != nil {
		t.Fatalf("legacy target connect: %v", err)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.targetPeer.ID != targetHost.ID() {
		t.Fatalf("legacy target = %s, want %s", node.targetPeer.ID, targetHost.ID())
	}
	if len(node.directUpgradeAttributions) != 0 {
		t.Fatal("legacy attempt created v1 direct-upgrade attribution")
	}
}

func TestConnectToRelayLegacyAttemptRevokesStaleV1UpgradeAttribution(t *testing.T) {
	clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()
	targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()
	relayHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new relay host: %v", err)
	}
	defer relayHost.Close()
	if err := clientHost.Connect(context.Background(), peer.AddrInfo{
		ID: targetHost.ID(), Addrs: targetHost.Addrs(),
	}); err != nil {
		t.Fatalf("connect existing target: %v", err)
	}

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = clientHost
	node.resetTransportContractForNewHostLocked()
	binding := directUpgradeAttemptBinding{
		hostInstanceID:      node.hostInstanceID,
		connectionAttemptID: "stale-v1-attempt",
		targetPeerID:        targetHost.ID().String(),
	}
	node.activeTargetAttemptID = binding.connectionAttemptID
	node.activeTargetAttemptPeerID = binding.targetPeerID
	node.directUpgradeAttributions = map[peer.ID]directUpgradeAttemptBinding{
		targetHost.ID(): binding,
	}
	node.directUpgradeBindings = map[peer.ID]directUpgradeAttemptBinding{
		targetHost.ID(): binding,
	}
	node.mu.Unlock()

	relayAddr := fmt.Sprintf("%s/p2p/%s", relayHost.Addrs()[0], relayHost.ID())
	ok, err := node.ConnectToRelay(relayAddr, targetHost.ID().String())
	if err != nil {
		t.Fatalf("legacy ConnectToRelay: %v", err)
	}
	if !ok {
		t.Fatal("legacy ConnectToRelay returned ok=false")
	}

	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.activeTargetAttemptID != "" || node.activeTargetAttemptPeerID != "" {
		t.Fatalf(
			"legacy attempt retained stale v1 identity: attempt=%q target=%q",
			node.activeTargetAttemptID,
			node.activeTargetAttemptPeerID,
		)
	}
	if len(node.directUpgradeAttributions) != 0 || len(node.directUpgradeBindings) != 0 {
		t.Fatalf(
			"legacy attempt retained stale v1 upgrade state: attributions=%d bindings=%d",
			len(node.directUpgradeAttributions),
			len(node.directUpgradeBindings),
		)
	}
}

func TestSupersededLegacyBoundaryCannotRevokeReplacementV1Attempt(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()
	legacyCtx, legacyInternalID := node.beginRelayAttempt()

	node.mu.Lock()
	node.hostInstanceID = "host-current"
	node.activeTargetAttemptID = "replacement-v1"
	node.activeTargetAttemptPeerID = "target-current"
	binding := directUpgradeAttemptBinding{
		hostInstanceID:      node.hostInstanceID,
		connectionAttemptID: node.activeTargetAttemptID,
		targetPeerID:        node.activeTargetAttemptPeerID,
	}
	node.directUpgradeAttributions = map[peer.ID]directUpgradeAttemptBinding{
		peer.ID("target-current"): binding,
	}
	_, replacementInternalID := node.beginRelayAttemptForTransaction(
		binding.connectionAttemptID,
		binding.targetPeerID,
		binding.hostInstanceID,
	)
	err := node.beginLegacyConnectionBoundaryLocked(legacyCtx, legacyInternalID)
	if !errors.Is(err, context.Canceled) {
		node.mu.Unlock()
		t.Fatalf("superseded legacy boundary error = %v, want context.Canceled", err)
	}
	if node.activeTargetAttemptID != binding.connectionAttemptID ||
		node.activeTargetAttemptPeerID != binding.targetPeerID {
		node.mu.Unlock()
		t.Fatal("superseded legacy boundary cleared replacement v1 identity")
	}
	if got := node.directUpgradeAttributions[peer.ID("target-current")]; got != binding {
		node.mu.Unlock()
		t.Fatal("superseded legacy boundary cleared replacement v1 attribution")
	}
	node.mu.Unlock()
	node.finishRelayAttempt(replacementInternalID)
}

func TestCancelledTargetDialDoesNotReinjectSupersededAddresses(t *testing.T) {
	clientHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()
	targetHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	currentAddr := multiaddr.StringCast("/ip4/127.0.0.1/tcp/31003/p2p-circuit")
	supersededAddr := multiaddr.StringCast("/ip4/192.0.2.1/tcp/41003")
	clientHost.Peerstore().AddAddr(targetHost.ID(), currentAddr, peerstore.PermanentAddrTTL)

	attemptCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err = connectTargetWithAddrs(
		attemptCtx,
		clientHost,
		"test",
		"cancelled target dial",
		targetHost.ID(),
		[]multiaddr.Multiaddr{supersededAddr},
		time.Second,
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled target dial error = %v, want context.Canceled", err)
	}
	for _, addr := range clientHost.Peerstore().Addrs(targetHost.ID()) {
		if addr.Equal(supersededAddr) {
			t.Fatalf("cancelled target dial reinjected superseded address %s", addr)
		}
	}
}

func TestSupersededTargetDialRetainsHostOwnedLateConnection(t *testing.T) {
	testCases := []struct {
		name       string
		connectErr error
	}{
		{name: "connect returns nil"},
		{name: "connect returns cancellation", connectErr: context.Canceled},
		{name: "identify wait returns cancellation", connectErr: fmt.Errorf("identify wait: %w", context.Canceled)},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			if err != nil {
				t.Fatalf("new client host: %v", err)
			}
			defer clientHost.Close()
			targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			if err != nil {
				t.Fatalf("new target host: %v", err)
			}
			defer targetHost.Close()
			relayHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			if err != nil {
				t.Fatalf("new relay host: %v", err)
			}
			defer relayHost.Close()

			targetInfo := peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}
			if err := clientHost.Connect(context.Background(), targetInfo); err != nil {
				t.Fatalf("connect existing target: %v", err)
			}
			existingConns := clientHost.Network().ConnsToPeer(targetHost.ID())
			if len(existingConns) == 0 {
				t.Fatal("existing target connection was not established")
			}
			existingConnIDs := make(map[string]struct{}, len(existingConns))
			for _, conn := range existingConns {
				existingConnIDs[conn.ID()] = struct{}{}
			}

			releaseDial := make(chan struct{})
			trackedNetwork := &lateConnectNetwork{Network: clientHost.Network()}
			lateConn := &closeTrackingConn{
				Conn: existingConns[0],
				id:   existingConns[0].ID() + "-late",
			}
			wrappedHost := &lateConnectHost{
				Host:         clientHost,
				network:      trackedNetwork,
				lateConn:     lateConn,
				dialStarted:  make(chan struct{}),
				releaseDial:  releaseDial,
				connectError: testCase.connectErr,
			}
			node := NewMobileNode()
			defer node.cancel()
			node.mu.Lock()
			node.h = wrappedHost
			node.resetTransportContractForNewHostLocked()
			node.activeTargetAttemptID = "attempt-a"
			node.activeTargetAttemptPeerID = targetHost.ID().String()
			hostInstanceID := node.hostInstanceID
			node.mu.Unlock()

			attemptCtx, internalAttemptID := node.beginRelayAttemptForTransaction(
				"attempt-a",
				targetHost.ID().String(),
				hostInstanceID,
			)
			attemptDone := make(chan error, 1)
			allowUnlock := make(chan struct{})
			var releaseDialOnce sync.Once
			var allowUnlockOnce sync.Once
			defer releaseDialOnce.Do(func() { close(releaseDial) })
			defer allowUnlockOnce.Do(func() { close(allowUnlock) })
			go func() {
				node.connectMu.Lock()
				attemptDone <- node.connectTargetViaRelay(
					attemptCtx,
					wrappedHost,
					"test",
					peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()},
					targetHost.ID(),
					false,
					"attempt-a",
					internalAttemptID,
				)
				<-allowUnlock
				node.connectMu.Unlock()
			}()

			select {
			case <-wrappedHost.dialStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("attempt A did not start target dial")
			}
			ack, err := node.ConnectToRelayV1(
				"",
				targetHost.ID().String(),
				"attempt-b",
				"test_supersede",
			)
			if err != nil {
				t.Fatalf("accept attempt B: %v", err)
			}
			if ack == nil || !ack.Accepted {
				t.Fatalf("attempt B acknowledgement = %+v, want accepted", ack)
			}

			releaseDialOnce.Do(func() { close(releaseDial) })
			select {
			case err := <-attemptDone:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("attempt A error = %v, want context.Canceled", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("attempt A did not finish after late dial completed")
			}

			remainingConns := wrappedHost.Network().ConnsToPeer(targetHost.ID())
			if len(remainingConns) != len(existingConnIDs)+1 {
				t.Fatalf("remaining target connections = %d, want %d existing plus one host-owned late connection", len(remainingConns), len(existingConnIDs)+1)
			}
			lateConnectionFound := false
			for _, conn := range remainingConns {
				if conn.ID() == lateConn.ID() {
					lateConnectionFound = true
				}
			}
			if !lateConnectionFound {
				t.Fatal("host-owned late connection was removed with superseded attempt A")
			}
			if lateConn.closed.Load() {
				t.Fatal("superseded attempt A closed a host-owned connection that attempt B may reuse")
			}

			node.CancelRelayAttempt()
			allowUnlockOnce.Do(func() { close(allowUnlock) })
		})
	}
}

func TestSupersededAttemptCannotStartRelaySideEffect(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	firstCtx, firstID := node.beginRelayAttemptForTransaction("attempt-a", "target", "host")
	defer node.finishRelayAttempt(firstID)
	secondCtx, secondID := node.beginRelayAttemptForTransaction("attempt-b", "target", "host")
	defer node.finishRelayAttempt(secondID)
	defer func() {
		if cancel := node.relayAttemptCancel; cancel != nil {
			cancel()
		}
	}()

	called := false
	err := node.runRelaySideEffectForAttempt(firstCtx, firstID, func() {
		called = true
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("stale relay side effect error = %v, want context.Canceled", err)
	}
	if called {
		t.Fatal("superseded attempt executed a relay side effect")
	}
	if err := secondCtx.Err(); err != nil {
		t.Fatalf("current attempt context unexpectedly cancelled: %v", err)
	}
}

func TestNewAttemptAcceptanceWaitsForStartedRelaySideEffect(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	firstCtx, firstID := node.beginRelayAttemptForTransaction("attempt-a", "target", "host")
	defer node.finishRelayAttempt(firstID)
	started := make(chan struct{})
	release := make(chan struct{})
	sideEffectDone := make(chan error, 1)
	go func() {
		sideEffectDone <- node.runRelaySideEffectForAttempt(firstCtx, firstID, func() {
			close(started)
			<-release
		})
	}()
	<-started

	secondAccepted := make(chan struct{})
	var secondID uint64
	go func() {
		_, secondID = node.beginRelayAttemptForTransaction("attempt-b", "target", "host")
		close(secondAccepted)
	}()
	select {
	case <-secondAccepted:
		t.Fatal("new attempt was accepted while an old relay side effect was still running")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	if err := <-sideEffectDone; err != nil {
		t.Fatalf("current relay side effect failed: %v", err)
	}
	select {
	case <-secondAccepted:
	case <-time.After(time.Second):
		t.Fatal("new attempt was not accepted after relay side effect completed")
	}
	node.finishRelayAttempt(secondID)
}

func TestOlderAttemptCannotCommitRelayAfterNewAttemptAccepted(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	relayHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new relay host: %v", err)
	}
	defer relayHost.Close()
	targetHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = h
	node.resetTransportContractForNewHostLocked()
	node.activeTargetAttemptID = "attempt-b"
	node.activeTargetAttemptPeerID = targetHost.ID().String()
	node.mu.Unlock()

	err = node.commitRelayPeerForAttempt(
		h,
		targetHost.ID(),
		peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()},
		"attempt-a",
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("stale relay commit error = %v, want context.Canceled", err)
	}
	node.mu.RLock()
	committedRelay := node.relayPeer.ID
	node.mu.RUnlock()
	if committedRelay != "" {
		t.Fatalf("stale attempt committed relay %s", committedRelay)
	}
}

func TestSupersededAttemptWaitCannotCloseReplacementRelayConnection(t *testing.T) {
	clientHost, err := libp2p.New()
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()
	relayHost, err := libp2p.New()
	if err != nil {
		t.Fatalf("new relay host: %v", err)
	}
	defer relayHost.Close()
	if err := clientHost.Connect(context.Background(), peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()}); err != nil {
		t.Fatalf("connect relay: %v", err)
	}

	node := NewMobileNode()
	defer node.cancel()
	firstCtx, firstID := node.beginRelayAttemptForTransaction("attempt-a", "target", "host")
	defer node.finishRelayAttempt(firstID)
	_, secondID := node.beginRelayAttemptForTransaction("attempt-b", "target", "host")
	defer node.finishRelayAttempt(secondID)

	err = node.waitForPeerDisconnectedForAttempt(
		firstCtx,
		firstID,
		clientHost,
		relayHost.ID(),
		"test",
		100*time.Millisecond,
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("stale wait error = %v, want context.Canceled", err)
	}
	if got := len(clientHost.Network().ConnsToPeer(relayHost.ID())); got == 0 {
		t.Fatal("superseded attempt closed the replacement relay connection")
	}
}

func TestProxyRecoveryCoordinatorSharesOneInFlightRecovery(t *testing.T) {
	coordinator := newProxyRecoveryCoordinator(time.Second)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	recoverOnce := func() error {
		calls.Add(1)
		close(started)
		<-release
		return nil
	}

	firstDone := make(chan error, 1)
	go func() { firstDone <- coordinator.run("target", recoverOnce) }()
	<-started

	secondDone := make(chan error, 1)
	go func() { secondDone <- coordinator.run("target", recoverOnce) }()
	select {
	case err := <-secondDone:
		t.Fatalf("joined recovery returned before the leader finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("recovery calls = %d, want 1 while recovery is in flight", got)
	}

	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("leader recovery error = %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("joined recovery error = %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("recovery calls = %d, want 1", got)
	}
}

func TestProxyStreamOpenStopsWithHostLifecycleContext(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	targetHost, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()

	node := NewMobileNode()
	node.mu.Lock()
	node.h = h
	node.targetPeer = peer.AddrInfo{ID: targetHost.ID()}
	node.mu.Unlock()
	node.cancel()

	_, err = node.openStreamWithRecovery(
		h,
		peer.AddrInfo{ID: targetHost.ID()},
		"/wxb_http",
		1,
		0,
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proxy stream error = %v, want host lifecycle cancellation", err)
	}
}

func TestProxyRecoveryRejectsRetryAfterTargetLifecycleChanges(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer h.Close()
	targetA, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new target A: %v", err)
	}
	defer targetA.Close()
	targetB, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatalf("new target B: %v", err)
	}
	defer targetB.Close()

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = h
	node.targetPeer = peer.AddrInfo{ID: targetB.ID()}
	node.mu.Unlock()

	_, _, err = node.proxyRetryTargetSnapshot(h, targetA.ID())
	if err == nil || !strings.Contains(err.Error(), "target lifecycle changed") {
		t.Fatalf("retry target error = %v, want target lifecycle changed", err)
	}
}

func TestProxyRecoveryClearsTargetDialBackoffBeforeReconnect(t *testing.T) {
	targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new target host: %v", err)
	}
	defer targetHost.Close()
	clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("new client host: %v", err)
	}
	defer clientHost.Close()
	if err := clientHost.Connect(context.Background(), peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}); err != nil {
		t.Fatalf("connect target: %v", err)
	}

	clientSwarm, ok := clientHost.Network().(*swarm.Swarm)
	if !ok {
		t.Fatalf("client network type = %T, want *swarm.Swarm", clientHost.Network())
	}
	targetAddr := targetHost.Addrs()[0]
	clientSwarm.Backoff().AddBackoff(targetHost.ID(), targetAddr)
	if !clientSwarm.Backoff().Backoff(targetHost.ID(), targetAddr) {
		t.Fatal("test setup did not install target dial backoff")
	}

	node := NewMobileNode()
	defer node.cancel()
	node.mu.Lock()
	node.h = clientHost
	node.targetPeer = peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}
	node.relayPeer = peer.AddrInfo{ID: targetHost.ID(), Addrs: targetHost.Addrs()}
	node.mu.Unlock()
	if err := node.reconnectTargetForProxyOnce(targetHost.ID().String()); err != nil {
		t.Fatalf("reconnectTargetForProxyOnce: %v", err)
	}
	if clientSwarm.Backoff().Backoff(targetHost.ID(), targetAddr) {
		t.Fatal("proxy recovery left target dial backoff active")
	}
}

func TestProxyRecoveryCoordinatorCoolsDownAfterFailure(t *testing.T) {
	coordinator := newProxyRecoveryCoordinator(time.Second)
	wantErr := errors.New("relay unavailable")
	var calls atomic.Int32
	recoverOnce := func() error {
		calls.Add(1)
		return wantErr
	}

	if err := coordinator.run("target", recoverOnce); !errors.Is(err, wantErr) {
		t.Fatalf("first recovery error = %v, want %v", err, wantErr)
	}
	if err := coordinator.run("target", recoverOnce); !errors.Is(err, errProxyRecoveryCoolingDown) {
		t.Fatalf("second recovery error = %v, want cooldown error", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("recovery calls = %d, want 1 during cooldown", got)
	}
}

func TestTransportPathEventsCarryStableEpochAndMonotonicSequence(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	handler := &pathEventCaptureHandler{messages: make(chan string, 2)}
	node.SetMessageHandler(handler)
	node.emitTransportStateAsync("target", "connecting", "none", "", "test_connecting")
	node.emitTransportStateAsync("target", "disconnected", "none", "", "test_disconnected")

	events := make([]PathEvent, 0, 2)
	for len(events) < 2 {
		select {
		case message := <-handler.messages:
			var event PathEvent
			if err := json.Unmarshal([]byte(message), &event); err != nil {
				t.Fatalf("unmarshal path event: %v", err)
			}
			events = append(events, event)
		case <-time.After(time.Second):
			t.Fatalf("received %d path events, want 2", len(events))
		}
	}

	if events[0].EventEpoch == 0 || events[1].EventEpoch == 0 {
		t.Fatalf("event epochs = [%d, %d], want non-zero", events[0].EventEpoch, events[1].EventEpoch)
	}
	if events[0].EventEpoch != events[1].EventEpoch {
		t.Fatalf("event epochs = [%d, %d], want one node epoch", events[0].EventEpoch, events[1].EventEpoch)
	}
	if events[0].EventSequence == events[1].EventSequence {
		t.Fatalf("event sequences = [%d, %d], want distinct values", events[0].EventSequence, events[1].EventSequence)
	}
	if events[0].EventSequence+events[1].EventSequence != 3 {
		t.Fatalf("event sequences = [%d, %d], want the first two values", events[0].EventSequence, events[1].EventSequence)
	}
}

func TestLockedTransportEventDispatchesWithoutWaitingForConnectionLock(t *testing.T) {
	node := NewMobileNode()
	defer node.cancel()

	handler := &pathEventCaptureHandler{messages: make(chan string, 1)}
	node.SetMessageHandler(handler)

	node.mu.Lock()
	node.emitTransportStateLocked("target", "connected", "none", "", "relay_ready")
	select {
	case message := <-handler.messages:
		var event PathEvent
		if err := json.Unmarshal([]byte(message), &event); err != nil {
			node.mu.Unlock()
			t.Fatalf("unmarshal path event: %v", err)
		}
		if event.Trigger != "relay_ready" || event.NetworkStatus != "connected" {
			node.mu.Unlock()
			t.Fatalf("event = %+v, want relay_ready connected", event)
		}
	case <-time.After(200 * time.Millisecond):
		node.mu.Unlock()
		t.Fatal("locked transport event waited for the connection lock")
	}
	node.mu.Unlock()
}

// RED/GREEN: ConnectToRelayV1 with an empty relayAddr must route the main NAS
// target through the Host-owned PeerConnectionRegistry (peer ID discovery), not
// the hard-coded legacy Relay A. The nas lease must stay active after the
// connect goroutine ends, and DisconnectTarget must release only the main NAS
// lease, keeping the shared transport alive while another purpose still holds
// a lease. The local host has no transports, so any legacy dial fails locally.
func TestConnectToRelayV1WithoutRelayUsesPeerConnectionRegistry(t *testing.T) {
	local, err := libp2p.New(libp2p.NoListenAddrs, libp2p.NoTransports)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer local.Close()
	runtime := newIdentifyHostRuntimeForTest(t, local)

	target := newTestPeerID(t)
	resolver := &fakeRegistryResolver{
		started: make(chan struct{}),
		result: peer.AddrInfo{ID: target, Addrs: []multiaddr.Multiaddr{
			multiaddr.StringCast("/ip4/127.0.0.1/tcp/4001"),
		}},
	}
	dialer := &fakeRegistryDialer{}
	fake, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   dialer,
		now:      func() time.Time { return time.Now() },
	})
	if err != nil {
		t.Fatalf("new fake registry: %v", err)
	}
	if err := runtime.registry.close(context.Background()); err != nil {
		t.Fatalf("close original registry: %v", err)
	}
	runtime.registry = fake

	node := NewMobileNode()
	defer node.Stop()
	node.mu.Lock()
	node.h = local
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()

	handler := &pathEventCaptureHandler{messages: make(chan string, 16)}
	node.SetMessageHandler(handler)

	ack, err := node.ConnectToRelayV1("", target.String(), "attempt-empty-relay-registry", "test_empty_relay_registry")
	if err != nil {
		t.Fatalf("ConnectToRelayV1: %v", err)
	}
	if ack == nil || !ack.Accepted || ack.ConnectionAttemptID != "attempt-empty-relay-registry" {
		t.Fatalf("ack = %+v, want accepted", ack)
	}

	// connect_complete with correct target projection and lease held.
	deadline := time.After(2 * time.Second) // deadlock guard only; no sleeps
	connected := false
	for !connected {
		select {
		case msg := <-handler.messages:
			var event PathEvent
			if err := json.Unmarshal([]byte(msg), &event); err != nil {
				t.Fatalf("unmarshal path event: %v", err)
			}
			if event.ConnectionAttemptID == "attempt-empty-relay-registry" && event.NetworkStatus == "connected" {
				connected = true
			}
		case <-deadline:
			t.Fatal("no connect_complete path event")
		}
	}
	node.mu.RLock()
	gotTarget := node.targetPeer.ID
	leaseID := node.mainNASLeaseID
	bindingRuntime := node.mainNASLeaseRuntime
	node.mu.RUnlock()
	if gotTarget != target {
		t.Fatalf("target projection = %s, want %s", gotTarget, target)
	}
	if leaseID == "" {
		t.Fatal("main NAS lease ID not held")
	}
	if bindingRuntime != runtime {
		t.Fatalf("main NAS lease runtime = %p, want %p", bindingRuntime, runtime)
	}

	// resolver/dialer exactly once.
	if got := resolver.callCount(); got != 1 {
		t.Fatalf("resolver calls = %d, want exactly 1", got)
	}
	if got := dialer.callCount(); got != 1 {
		t.Fatalf("dialer calls = %d, want exactly 1", got)
	}

	// main NAS lease still active after the connect goroutine ended.
	if !runtime.registry.hasLease(leaseID) {
		t.Fatal("main NAS lease is not active after connect completed")
	}

	// another-purpose lease on the same target reuses the shared transport.
	appLease, err := node.AcquirePeerConnectionV1(target.String(), "app", "app-request")
	if err != nil {
		t.Fatalf("acquire app lease: %v", err)
	}
	if !runtime.registry.hasLease(appLease.LeaseID) {
		t.Fatal("app lease is not active")
	}
	if got := resolver.callCount(); got != 1 {
		t.Fatalf("resolver calls after app acquire = %d, want 1", got)
	}
	if got := dialer.callCount(); got != 1 {
		t.Fatalf("dialer calls after app acquire = %d, want 1", got)
	}
	if got := dialer.transport.releaseCount(); got != 0 {
		t.Fatalf("transport releases before disconnect = %d, want 0", got)
	}

	// DisconnectTarget releases only the main NAS lease.
	if err := node.DisconnectTarget(); err != nil {
		t.Fatalf("DisconnectTarget: %v", err)
	}
	if runtime.registry.hasLease(leaseID) {
		t.Fatal("main NAS lease still active after DisconnectTarget")
	}
	node.mu.RLock()
	gotMain := node.mainNASLeaseID
	gotMainTarget := node.mainNASLeaseTarget
	gotMainRuntime := node.mainNASLeaseRuntime
	gotProj := node.targetPeer.ID
	gotAttemptID := node.activeTargetAttemptID
	gotAttemptPeer := node.activeTargetAttemptPeerID
	node.mu.RUnlock()
	if gotMain != "" {
		t.Fatal("main NAS lease binding not cleared")
	}
	if gotMainTarget != "" {
		t.Fatal("main NAS lease target not cleared")
	}
	if gotMainRuntime != nil {
		t.Fatal("main NAS lease runtime not cleared")
	}
	if gotProj != "" {
		t.Fatalf("target projection = %s, want cleared", gotProj)
	}
	if gotAttemptID != "" || gotAttemptPeer != "" {
		t.Fatal("active target attempt not cleared")
	}
	if !runtime.registry.hasLease(appLease.LeaseID) {
		t.Fatal("app lease released by DisconnectTarget")
	}
	if got := dialer.transport.releaseCount(); got != 0 {
		t.Fatalf("shared transport released with main lease = %d, want 0", got)
	}
}

// RED/GREEN regression: a failed Registry release must surface its error while
// preserving the main NAS binding, target projection, active attempt, and the
// last emitted path-event sequence/status. No disconnected event is emitted.
func TestDisconnectTargetKeepsBindingWhenRegistryReleaseFails(t *testing.T) {
	local, err := libp2p.New(libp2p.NoListenAddrs, libp2p.NoTransports)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer local.Close()
	runtime := newIdentifyHostRuntimeForTest(t, local)

	target := newTestPeerID(t)
	resolver := &fakeRegistryResolver{result: peer.AddrInfo{ID: target, Addrs: []multiaddr.Multiaddr{
		multiaddr.StringCast("/ip4/127.0.0.1/tcp/4001"),
	}}}
	releaseErr := errors.New("registry transport release failed")
	dialer := &fixedTransportRegistryDialer{transport: &flakyRegistryTransportLease{failures: 1, err: releaseErr}}
	fake, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   dialer,
		now:      func() time.Time { return time.Now() },
	})
	if err != nil {
		t.Fatalf("new fake registry: %v", err)
	}
	if err := runtime.registry.close(context.Background()); err != nil {
		t.Fatalf("close original registry: %v", err)
	}
	runtime.registry = fake

	node := NewMobileNode()
	defer node.Stop()
	node.mu.Lock()
	node.h = local
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()

	handler := &pathEventCaptureHandler{messages: make(chan string, 16)}
	node.SetMessageHandler(handler)

	ack, err := node.ConnectToRelayV1("", target.String(), "attempt-release-fail", "test_release_fail")
	if err != nil {
		t.Fatalf("ConnectToRelayV1: %v", err)
	}
	if ack == nil || !ack.Accepted || ack.ConnectionAttemptID != "attempt-release-fail" {
		t.Fatalf("ack = %+v, want accepted", ack)
	}

	deadline := time.After(2 * time.Second) // deadlock guard only; no sleeps
	connected := false
	for !connected {
		select {
		case msg := <-handler.messages:
			var event PathEvent
			if err := json.Unmarshal([]byte(msg), &event); err != nil {
				t.Fatalf("unmarshal path event: %v", err)
			}
			if event.ConnectionAttemptID == "attempt-release-fail" && event.NetworkStatus == "connected" {
				connected = true
			}
		case <-deadline:
			t.Fatal("no connect_complete path event")
		}
	}

	node.mu.RLock()
	leaseID := node.mainNASLeaseID
	leaseTarget := node.mainNASLeaseTarget
	leaseRuntime := node.mainNASLeaseRuntime
	proj := node.targetPeer.ID
	attemptID := node.activeTargetAttemptID
	seqBefore := node.pathEventSequence.Load()
	statusBefore := node.lastPathEventStatus
	node.mu.RUnlock()

	if err := node.DisconnectTarget(); !errors.Is(err, releaseErr) {
		t.Fatalf("DisconnectTarget error = %v, want %v", err, releaseErr)
	}

	node.mu.RLock()
	gotLeaseID := node.mainNASLeaseID
	gotLeaseTarget := node.mainNASLeaseTarget
	gotLeaseRuntime := node.mainNASLeaseRuntime
	gotProj := node.targetPeer.ID
	gotAttempt := node.activeTargetAttemptID
	gotSeq := node.pathEventSequence.Load()
	gotStatus := node.lastPathEventStatus
	node.mu.RUnlock()

	if gotLeaseID != leaseID || gotLeaseTarget != leaseTarget || gotLeaseRuntime != leaseRuntime {
		t.Fatal("main NAS binding changed on release failure")
	}
	if gotProj != proj {
		t.Fatalf("target projection changed on release failure: %s -> %s", proj, gotProj)
	}
	if gotAttempt != attemptID {
		t.Fatalf("active attempt changed on release failure: %s -> %s", attemptID, gotAttempt)
	}
	if gotSeq != seqBefore {
		t.Fatalf("path event sequence advanced on release failure: %d -> %d", seqBefore, gotSeq)
	}
	if gotStatus != statusBefore {
		t.Fatalf("path event status changed on release failure: %q -> %q", statusBefore, gotStatus)
	}
	if statusBefore != "connected" {
		t.Fatalf("path event status before disconnect = %q, want connected", statusBefore)
	}
}

// RED/GREEN: a Registry release that blocks must not pollute a same-target
// attempt accepted while the release is in flight. The old binding is cleared
// (it was really released), but the target projection, the new active attempt,
// and the path-event sequence/status are left untouched; no old disconnected
// event is emitted.
func TestDisconnectTargetDoesNotPolluteNewAttemptDuringRegistryRelease(t *testing.T) {
	local, err := libp2p.New(libp2p.NoListenAddrs, libp2p.NoTransports)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer local.Close()
	runtime := newIdentifyHostRuntimeForTest(t, local)

	target := newTestPeerID(t)
	resolver := &fakeRegistryResolver{result: peer.AddrInfo{ID: target, Addrs: []multiaddr.Multiaddr{
		multiaddr.StringCast("/ip4/127.0.0.1/tcp/4001"),
	}}}
	blocking := &blockingRegistryTransportLease{started: make(chan struct{}), unblock: make(chan struct{})}
	dialer := &fixedTransportRegistryDialer{transport: blocking}
	fake, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   dialer,
		now:      func() time.Time { return time.Now() },
	})
	if err != nil {
		t.Fatalf("new fake registry: %v", err)
	}
	if err := runtime.registry.close(context.Background()); err != nil {
		t.Fatalf("close original registry: %v", err)
	}
	runtime.registry = fake

	node := NewMobileNode()
	defer node.Stop()
	node.mu.Lock()
	node.h = local
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()

	handler := &pathEventCaptureHandler{messages: make(chan string, 16)}
	node.SetMessageHandler(handler)

	ack, err := node.ConnectToRelayV1("", target.String(), "attempt-old", "test_old")
	if err != nil {
		t.Fatalf("ConnectToRelayV1: %v", err)
	}
	if ack == nil || !ack.Accepted {
		t.Fatalf("ack = %+v, want accepted", ack)
	}

	deadline := time.After(2 * time.Second) // deadlock guard only; no sleeps
	connected := false
	for !connected {
		select {
		case msg := <-handler.messages:
			var event PathEvent
			if err := json.Unmarshal([]byte(msg), &event); err != nil {
				t.Fatalf("unmarshal path event: %v", err)
			}
			if event.ConnectionAttemptID == "attempt-old" && event.NetworkStatus == "connected" {
				connected = true
			}
		case <-deadline:
			t.Fatal("no connect_complete path event")
		}
	}

	// Start disconnect; it blocks inside the Registry transport release.
	done := make(chan error, 1)
	go func() { done <- node.DisconnectTarget() }()

	// Wait until the release is blocked, then simulate a same-target replacement
	// attempt accepted while the old release is still in flight.
	select {
	case <-blocking.started:
	case <-time.After(2 * time.Second):
		t.Fatal("registry release did not start")
	}
	node.mu.Lock()
	node.activeTargetAttemptID = "attempt-new"
	node.activeTargetAttemptPeerID = target.String()
	proj := node.targetPeer.ID
	seqBefore := node.pathEventSequence.Load()
	statusBefore := node.lastPathEventStatus
	node.mu.Unlock()

	close(blocking.unblock)
	if err := <-done; err != nil {
		t.Fatalf("DisconnectTarget: %v", err)
	}

	node.mu.RLock()
	gotLeaseID := node.mainNASLeaseID
	gotLeaseTarget := node.mainNASLeaseTarget
	gotLeaseRuntime := node.mainNASLeaseRuntime
	gotProj := node.targetPeer.ID
	gotAttemptID := node.activeTargetAttemptID
	gotAttemptPeer := node.activeTargetAttemptPeerID
	gotSeq := node.pathEventSequence.Load()
	gotStatus := node.lastPathEventStatus
	node.mu.RUnlock()

	if gotLeaseID != "" || gotLeaseTarget != "" || gotLeaseRuntime != nil {
		t.Fatal("released main NAS binding not cleared")
	}
	if gotProj != proj {
		t.Fatalf("target projection changed: %s -> %s", proj, gotProj)
	}
	if gotAttemptID != "attempt-new" || gotAttemptPeer != target.String() {
		t.Fatalf("new active attempt not preserved: (%s, %s)", gotAttemptID, gotAttemptPeer)
	}
	if gotSeq != seqBefore {
		t.Fatalf("path event sequence advanced: %d -> %d", seqBefore, gotSeq)
	}
	if gotStatus != statusBefore {
		t.Fatalf("path event status changed: %q -> %q", statusBefore, gotStatus)
	}
	if statusBefore != "connected" {
		t.Fatalf("path event status before disconnect = %q, want connected", statusBefore)
	}
}

// RED/GREEN: when a successful explicit legacy transaction replaces the
// target projection, the previous Registry-owned main NAS lease is no longer
// keyed by the current target. DisconnectTarget must still release that stale
// main lease, while preserving an app lease and its shared transport.
func TestDisconnectTargetReleasesMainLeaseAfterLegacyTargetSwitch(t *testing.T) {
	local, err := libp2p.New(libp2p.NoListenAddrs, libp2p.NoTransports)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer local.Close()
	runtime := newIdentifyHostRuntimeForTest(t, local)

	oldTarget := newTestPeerID(t)
	newTarget := newTestPeerID(t)
	transport := &fakeRegistryTransportLease{}
	fake, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{result: peer.AddrInfo{ID: oldTarget, Addrs: []multiaddr.Multiaddr{
			multiaddr.StringCast("/ip4/127.0.0.1/tcp/4001"),
		}}},
		dialer: &fixedTransportRegistryDialer{transport: transport},
		now:    func() time.Time { return time.Now() },
	})
	if err != nil {
		t.Fatalf("new fake registry: %v", err)
	}
	if err := runtime.registry.close(context.Background()); err != nil {
		t.Fatalf("close original registry: %v", err)
	}
	runtime.registry = fake

	node := NewMobileNode()
	defer node.Stop()
	node.mu.Lock()
	node.h = local
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()

	mainLease, err := node.AcquirePeerConnectionV1(oldTarget.String(), "nas", "legacy-switch-main")
	if err != nil {
		t.Fatalf("acquire main lease: %v", err)
	}
	appLease, err := node.AcquirePeerConnectionV1(oldTarget.String(), "app", "legacy-switch-app")
	if err != nil {
		t.Fatalf("acquire app lease: %v", err)
	}

	// Reproduce the committed state immediately before the explicit legacy
	// target connection replaces the projection. The commit helper is the same
	// target mutation used by the legacy relay path, without a network fixture.
	node.mu.Lock()
	node.activeTargetAttemptID = "attempt-old"
	node.activeTargetAttemptPeerID = oldTarget.String()
	node.mainNASLeaseID = mainLease.LeaseID
	node.mainNASLeaseTarget = oldTarget
	node.mainNASLeaseRuntime = runtime
	node.targetPeer = peer.AddrInfo{ID: oldTarget}
	node.activeTargetAttemptID = "attempt-legacy"
	node.activeTargetAttemptPeerID = newTarget.String()
	node.mu.Unlock()
	if err := node.commitTargetPeerForAttempt(local, newTarget, nil, "attempt-legacy"); err != nil {
		t.Fatalf("commit explicit legacy target: %v", err)
	}

	if !runtime.registry.hasLease(mainLease.LeaseID) {
		t.Fatal("main lease unexpectedly disappeared before disconnect")
	}
	if node.targetPeer.ID == oldTarget {
		t.Fatal("legacy target switch did not replace target projection")
	}

	if err := node.DisconnectTarget(); err != nil {
		t.Fatalf("DisconnectTarget: %v", err)
	}
	if runtime.registry.hasLease(mainLease.LeaseID) {
		t.Fatal("stale main NAS lease survived DisconnectTarget after legacy target switch")
	}
	if !runtime.registry.hasLease(appLease.LeaseID) {
		t.Fatal("DisconnectTarget released the app lease")
	}
	if got := transport.releaseCount(); got != 0 {
		t.Fatalf("shared transport releases = %d, want 0 while app lease remains", got)
	}
	node.mu.RLock()
	gotLeaseID := node.mainNASLeaseID
	gotLeaseTarget := node.mainNASLeaseTarget
	gotLeaseRuntime := node.mainNASLeaseRuntime
	node.mu.RUnlock()
	if gotLeaseID != "" || gotLeaseTarget != "" || gotLeaseRuntime != nil {
		t.Fatal("stale main NAS lease binding not cleared")
	}
}

// RED/GREEN: releasing a stale Registry lease may block while a replacement
// v1 attempt for the current legacy target is accepted. Once the old lease is
// released, the stale disconnect must fence on host/runtime/target/attempt and
// leave the replacement target and its events untouched.
func TestDisconnectTargetStaleLeaseDoesNotPolluteReplacementAttempt(t *testing.T) {
	local, err := libp2p.New(libp2p.NoListenAddrs, libp2p.NoTransports)
	if err != nil {
		t.Fatalf("new host: %v", err)
	}
	defer local.Close()
	runtime := newIdentifyHostRuntimeForTest(t, local)

	oldTarget := newTestPeerID(t)
	newTarget := newTestPeerID(t)
	blocking := &blockingRegistryTransportLease{started: make(chan struct{}), unblock: make(chan struct{})}
	resolver := &fakeRegistryResolver{result: peer.AddrInfo{ID: oldTarget, Addrs: []multiaddr.Multiaddr{
		multiaddr.StringCast("/ip4/127.0.0.1/tcp/4001"),
	}}}
	fake, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver,
		dialer:   &fixedTransportRegistryDialer{transport: blocking},
		now:      func() time.Time { return time.Now() },
	})
	if err != nil {
		t.Fatalf("new fake registry: %v", err)
	}
	if err := runtime.registry.close(context.Background()); err != nil {
		t.Fatalf("close original registry: %v", err)
	}
	runtime.registry = fake

	node := NewMobileNode()
	defer func() {
		select {
		case <-blocking.unblock:
		default:
			close(blocking.unblock)
		}
		node.Stop()
	}()
	node.mu.Lock()
	node.h = local
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()

	mainLease, err := node.AcquirePeerConnectionV1(oldTarget.String(), "nas", "legacy-switch-main")
	if err != nil {
		t.Fatalf("acquire main lease: %v", err)
	}
	node.mu.Lock()
	node.mainNASLeaseID = mainLease.LeaseID
	node.mainNASLeaseTarget = oldTarget
	node.mainNASLeaseRuntime = runtime
	node.targetPeer = peer.AddrInfo{ID: newTarget}
	node.activeTargetAttemptID = "attempt-legacy"
	node.activeTargetAttemptPeerID = newTarget.String()
	node.mu.Unlock()

	done := make(chan error, 1)
	go func() { done <- node.DisconnectTarget() }()
	select {
	case <-blocking.started:
	case <-time.After(2 * time.Second):
		t.Fatal("stale lease release did not start")
	}

	node.mu.Lock()
	node.activeTargetAttemptID = "attempt-new"
	node.activeTargetAttemptPeerID = newTarget.String()
	projectionBefore := node.targetPeer.ID
	sequenceBefore := node.pathEventSequence.Load()
	statusBefore := node.lastPathEventStatus
	node.mu.Unlock()
	close(blocking.unblock)
	if err := <-done; err != nil {
		t.Fatalf("DisconnectTarget: %v", err)
	}

	node.mu.RLock()
	gotLeaseID := node.mainNASLeaseID
	gotLeaseTarget := node.mainNASLeaseTarget
	gotLeaseRuntime := node.mainNASLeaseRuntime
	gotTarget := node.targetPeer.ID
	gotAttemptID := node.activeTargetAttemptID
	gotAttemptPeer := node.activeTargetAttemptPeerID
	gotSequence := node.pathEventSequence.Load()
	gotStatus := node.lastPathEventStatus
	node.mu.RUnlock()
	if gotLeaseID != "" || gotLeaseTarget != "" || gotLeaseRuntime != nil {
		t.Fatal("released stale main NAS binding not cleared")
	}
	if gotTarget != projectionBefore {
		t.Fatalf("replacement target projection changed: %s -> %s", projectionBefore, gotTarget)
	}
	if gotAttemptID != "attempt-new" || gotAttemptPeer != newTarget.String() {
		t.Fatalf("replacement attempt = (%s, %s), want attempt-new/%s", gotAttemptID, gotAttemptPeer, newTarget)
	}
	if gotSequence != sequenceBefore {
		t.Fatalf("path event sequence changed: %d -> %d", sequenceBefore, gotSequence)
	}
	if gotStatus != statusBefore {
		t.Fatalf("path event status changed: %q -> %q", statusBefore, gotStatus)
	}
}
