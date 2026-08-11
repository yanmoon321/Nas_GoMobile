package nasapp

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
)

func TestPeerConnectionRegistryProxyAuthorizationBindsAllCapabilities(t *testing.T) {
	target := newTestPeerID(t)
	otherTarget := newTestPeerID(t)
	now := time.Now()
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{dialSet: resolvedDialSet{
			peerID: target,
			candidates: []resolvedDialCandidate{{
				addr: targetAwareProxyTestAddr(t), source: peerAddressSourceDirectory, expiresAt: now.Add(time.Minute),
			}},
		}},
		dialer: &fakeRegistryDialer{},
		now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	request := peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeMailbox, requestID: "mailbox-request",
	}
	first, err := registry.acquire(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if first.leaseID == "" || first.proxyCapability == "" || first.leaseID == first.proxyCapability {
		t.Fatalf("lease capabilities are not independent: lease=%q proxy=%q", first.leaseID, first.proxyCapability)
	}
	if len(first.leaseID) != peerConnectionCapabilityEncodedLen || len(first.proxyCapability) != peerConnectionCapabilityEncodedLen {
		t.Fatal("lease capabilities are not 192-bit base64url tokens")
	}
	permit, err := registry.authorizeProxy(
		first.leaseID,
		first.proxyCapability,
		target,
		peerConnectionPurposeMailbox,
		"/wxb_http",
	)
	if err != nil {
		t.Fatalf("authorize exact lease: %v", err)
	}
	permit.close()

	checks := []struct {
		name       string
		leaseID    string
		capability string
		target     peer.ID
		purpose    peerConnectionPurpose
	}{
		{name: "wrong lease", leaseID: "wrong", capability: first.proxyCapability, target: target, purpose: first.purpose},
		{name: "wrong capability", leaseID: first.leaseID, capability: "wrong", target: target, purpose: first.purpose},
		{name: "wrong target", leaseID: first.leaseID, capability: first.proxyCapability, target: otherTarget, purpose: first.purpose},
		{name: "wrong purpose", leaseID: first.leaseID, capability: first.proxyCapability, target: target, purpose: peerConnectionPurposeNAS},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			if _, err := registry.authorizeProxy(check.leaseID, check.capability, check.target, check.purpose, "/wxb_http"); !errors.Is(err, errPeerConnectionProxyUnauthorized) {
				t.Fatalf("authorizeProxy() error = %v, want unauthorized", err)
			}
		})
	}

	if err := registry.release(first.leaseID); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.authorizeProxy(first.leaseID, first.proxyCapability, target, first.purpose, "/wxb_http"); !errors.Is(err, errPeerConnectionProxyUnauthorized) {
		t.Fatalf("released lease authorization = %v, want unauthorized", err)
	}
	second, err := registry.acquire(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if second.leaseID == first.leaseID || second.proxyCapability == first.proxyCapability {
		t.Fatal("released request reused a lease or proxy capability")
	}
}

func TestPeerConnectionRegistryReleaseWaitsForInFlightProxyPermit(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Now()
	transport := &fakeRegistryTransportLease{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{dialSet: resolvedDialSet{
			peerID: target,
			candidates: []resolvedDialCandidate{{
				addr: targetAwareProxyTestAddr(t), source: peerAddressSourceDirectory, expiresAt: now.Add(time.Minute),
			}},
		}},
		dialer: &fixedTransportRegistryDialer{transport: transport},
		now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeMailbox, requestID: "permit-release",
	})
	if err != nil {
		t.Fatal(err)
	}
	permit, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	)
	if err != nil {
		t.Fatal(err)
	}
	releaseDone := make(chan error, 1)
	go func() { releaseDone <- registry.release(lease.leaseID) }()
	select {
	case err := <-releaseDone:
		t.Fatalf("lease release returned before permit drain: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if got := transport.releaseCount(); got != 0 {
		t.Fatalf("transport released while request permit active: %d", got)
	}
	if _, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	); !errors.Is(err, errPeerConnectionProxyUnauthorized) {
		t.Fatalf("release did not revoke new proxy authorization: %v", err)
	}
	permit.close()
	select {
	case err := <-releaseDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("lease release did not resume after permit drain")
	}
	if got := transport.releaseCount(); got != 1 {
		t.Fatalf("transport release count=%d, want 1", got)
	}
}

func TestPeerConnectionRegistryProxyCapabilityExpiresAndRefreshes(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_800_000_000, 0)
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{dialSet: resolvedDialSet{
			peerID: target,
			candidates: []resolvedDialCandidate{{
				addr: targetAwareProxyTestAddr(t), source: peerAddressSourceDirectory, expiresAt: now.Add(time.Hour),
			}},
		}},
		dialer:             &fakeRegistryDialer{},
		now:                func() time.Time { return now },
		proxyCapabilityTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "expiring",
	})
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := registry.refreshProxyCapability(lease.leaseID)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.proxyCapability != lease.proxyCapability || unchanged.proxyExpiresAt != lease.proxyExpiresAt {
		t.Fatal("refresh rotated an unexpired proxy capability")
	}
	now = now.Add(time.Minute)
	if _, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	); !errors.Is(err, errPeerConnectionProxyUnauthorized) {
		t.Fatalf("expired capability authorization=%v", err)
	}
	refreshed, err := registry.refreshProxyCapability(lease.leaseID)
	if err != nil {
		t.Fatal(err)
	}
	if refreshed.leaseID != lease.leaseID || refreshed.proxyCapability == lease.proxyCapability ||
		!refreshed.proxyExpiresAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("refreshed lease=%+v original=%+v", refreshed, lease)
	}
	if _, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	); !errors.Is(err, errPeerConnectionProxyUnauthorized) {
		t.Fatalf("rotated capability remained valid: %v", err)
	}
	permit, err := registry.authorizeProxy(
		refreshed.leaseID, refreshed.proxyCapability, target, refreshed.purpose, "/wxb_http",
	)
	if err != nil {
		t.Fatal(err)
	}
	permit.close()
}

func TestPeerConnectionRegistryBoundsLeasesAndProxyPermitsPerPeer(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Now()
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{dialSet: resolvedDialSet{
			peerID: target,
			candidates: []resolvedDialCandidate{{
				addr: targetAwareProxyTestAddr(t), source: peerAddressSourceDirectory, expiresAt: now.Add(time.Minute),
			}},
		}},
		dialer:    &fakeRegistryDialer{},
		now:       func() time.Time { return now },
		maxLeases: 2, maxLeasesPerPeer: 1, maxPermits: 2, maxPermitsPerPeer: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	request := peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeMailbox, requestID: "bounded",
	}
	lease, err := registry.acquire(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := registry.acquire(context.Background(), request)
	if err != nil || replay.leaseID != lease.leaseID {
		t.Fatalf("idempotent acquire consumed capacity: lease=%+v err=%v", replay, err)
	}
	if _, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "second",
	}); !errors.Is(err, errPeerConnectionRegistryCapacity) {
		t.Fatalf("second per-peer lease error=%v, want capacity", err)
	}
	permit, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	); !errors.Is(err, errPeerConnectionRegistryCapacity) {
		t.Fatalf("second per-peer permit error=%v, want capacity", err)
	}
	permit.close()
}

func TestPeerConnectionRegistryBoundsGlobalLeasesAndProxyPermits(t *testing.T) {
	now := time.Now()
	firstTarget := newTestPeerID(t)
	secondTarget := newTestPeerID(t)
	resolver := &multiTargetRegistryResolver{sets: map[peer.ID]resolvedDialSet{
		firstTarget:  proxyTestDialSet(t, firstTarget, now),
		secondTarget: proxyTestDialSet(t, secondTarget, now),
	}}
	leaseBounded, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver, dialer: &fakeRegistryDialer{}, now: func() time.Time { return now },
		maxLeases: 1, maxLeasesPerPeer: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leaseBounded.acquire(context.Background(), peerConnectionAcquireRequest{
		target: firstTarget, purpose: peerConnectionPurposeNAS, requestID: "first",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := leaseBounded.acquire(context.Background(), peerConnectionAcquireRequest{
		target: secondTarget, purpose: peerConnectionPurposeMailbox, requestID: "second",
	}); !errors.Is(err, errPeerConnectionRegistryCapacity) {
		t.Fatalf("global lease capacity error=%v", err)
	}

	permitBounded, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: resolver, dialer: &fakeRegistryDialer{}, now: func() time.Time { return now },
		maxPermits: 1, maxPermitsPerPeer: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	firstLease, err := permitBounded.acquire(context.Background(), peerConnectionAcquireRequest{
		target: firstTarget, purpose: peerConnectionPurposeNAS, requestID: "first",
	})
	if err != nil {
		t.Fatal(err)
	}
	secondLease, err := permitBounded.acquire(context.Background(), peerConnectionAcquireRequest{
		target: secondTarget, purpose: peerConnectionPurposeMailbox, requestID: "second",
	})
	if err != nil {
		t.Fatal(err)
	}
	permit, err := permitBounded.authorizeProxy(
		firstLease.leaseID, firstLease.proxyCapability, firstTarget, firstLease.purpose, "/wxb_http",
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := permitBounded.authorizeProxy(
		secondLease.leaseID, secondLease.proxyCapability, secondTarget, secondLease.purpose, "/wxb_http",
	); !errors.Is(err, errPeerConnectionRegistryCapacity) {
		t.Fatalf("global permit capacity error=%v", err)
	}
	permit.close()
}

func TestPeerConnectionRegistryCloseWaitsForInFlightProxyPermit(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Now()
	transport := &fakeRegistryTransportLease{}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{dialSet: resolvedDialSet{
			peerID: target,
			candidates: []resolvedDialCandidate{{
				addr: targetAwareProxyTestAddr(t), source: peerAddressSourceDirectory, expiresAt: now.Add(time.Minute),
			}},
		}},
		dialer: &fixedTransportRegistryDialer{transport: transport},
		now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := registry.acquire(context.Background(), peerConnectionAcquireRequest{
		target: target, purpose: peerConnectionPurposeNAS, requestID: "close-permit",
	})
	if err != nil {
		t.Fatal(err)
	}
	permit, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	)
	if err != nil {
		t.Fatal(err)
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- registry.close(context.Background()) }()
	select {
	case err := <-closeDone:
		t.Fatalf("Registry Close returned before permit drain: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if got := transport.releaseCount(); got != 0 {
		t.Fatalf("Registry Close released transport while permit active: %d", got)
	}
	if _, err := registry.authorizeProxy(
		lease.leaseID, lease.proxyCapability, target, lease.purpose, "/wxb_http",
	); !errors.Is(err, errPeerConnectionProxyUnauthorized) {
		t.Fatalf("Registry Close did not revoke new permits: %v", err)
	}
	permit.close()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Registry Close did not resume after permit drain")
	}
	if got := transport.releaseCount(); got != 1 {
		t.Fatalf("Registry Close transport release count=%d, want 1", got)
	}
}

func TestTargetAwareProxyRoutesOnlyAuthorizedLeaseAndStripsControlHeaders(t *testing.T) {
	targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer targetHost.Close()

	var received atomic.Int32
	targetHost.SetStreamHandler(protocol.ID("/wxb_http"), func(stream network.Stream) {
		defer stream.Close()
		request, readErr := http.ReadRequest(bufio.NewReader(stream))
		if readErr != nil {
			return
		}
		defer request.Body.Close()
		for _, header := range proxyControlHeaderNames {
			if request.Header.Get(header) != "" {
				return
			}
		}
		if request.Header.Get(proxyStreamProtocolHeader) != "" {
			return
		}
		if request.Header.Get(legacyProxyTargetPeerIDHeader) != "" {
			return
		}
		received.Add(1)
		body := "mailbox-ok"
		_ = (&http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Proto:      "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
			Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)),
		}).Write(stream)
	})

	clientHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer clientHost.Close()

	now := time.Now()
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &fakeRegistryResolver{dialSet: resolvedDialSet{
			peerID: targetHost.ID(),
			candidates: []resolvedDialCandidate{{
				addr: targetHost.Addrs()[0], source: peerAddressSourceDirectory, expiresAt: now.Add(time.Minute),
			}},
		}},
		dialer: &hostPeerConnectionDialer{host: clientHost, manager: clientHost.ConnManager()},
		now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.close(context.Background())
	drained := make(chan struct{})
	close(drained)
	runtime := &identifyHostRuntime{
		hostInstanceID: "proxy-host", registry: registry, drained: drained,
	}
	node := NewMobileNode()
	node.mu.Lock()
	node.h = clientHost
	node.ctx = context.Background()
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()

	lease, err := node.AcquirePeerConnectionV1(targetHost.ID().String(), "mailbox", "mailbox-proxy")
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/mailbox/sync", nil)
	setTargetAwareProxyHeaders(request.Header, lease)
	request.Header.Set(legacyProxyTargetPeerIDHeader, targetHost.ID().String())
	request.Header.Set(proxyStreamProtocolHeader, "/wxb_http")
	recorder := httptest.NewRecorder()
	node.handleProxyRequest(recorder, request)
	response := recorder.Result()
	body, _ := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK || string(body) != "mailbox-ok" || received.Load() != 1 {
		t.Fatalf("authorized proxy response status=%d body=%q received=%d", response.StatusCode, body, received.Load())
	}
	if node.targetPeer.ID != "" || node.activeTargetAttemptID != "" {
		t.Fatal("auxiliary proxy request polluted main NAS target or v1 attempt")
	}

	forbidden := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/mailbox/sync", nil)
	setTargetAwareProxyHeaders(forbidden.Header, lease)
	forbidden.Header.Set(proxyCapabilityHeader, strings.Repeat("A", peerConnectionCapabilityEncodedLen))
	forbidden.Header.Set(proxyStreamProtocolHeader, "/wxb_http")
	forbiddenRecorder := httptest.NewRecorder()
	node.handleProxyRequest(forbiddenRecorder, forbidden)
	if forbiddenRecorder.Code != http.StatusForbidden || received.Load() != 1 {
		t.Fatalf("forged capability status=%d received=%d", forbiddenRecorder.Code, received.Load())
	}

	wrongProtocol := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/mailbox/sync", nil)
	setTargetAwareProxyHeaders(wrongProtocol.Header, lease)
	wrongProtocol.Header.Set(proxyStreamProtocolHeader, "/arbitrary")
	wrongProtocolRecorder := httptest.NewRecorder()
	node.handleProxyRequest(wrongProtocolRecorder, wrongProtocol)
	if wrongProtocolRecorder.Code != http.StatusForbidden || received.Load() != 1 {
		t.Fatalf("forbidden protocol status=%d received=%d", wrongProtocolRecorder.Code, received.Load())
	}
}

func TestTargetAwareProxyRejectsPartialOrDuplicateControlHeaders(t *testing.T) {
	node := NewMobileNode()
	for _, test := range []struct {
		name    string
		prepare func(http.Header)
	}{
		{name: "partial", prepare: func(headers http.Header) {
			headers.Set(proxyTargetPeerIDHeader, "target")
		}},
		{name: "duplicate", prepare: func(headers http.Header) {
			headers.Set(proxyTargetPeerIDHeader, "target")
			headers.Add(proxyTargetPeerIDHeader, "target")
			headers.Set(proxyLeaseIDHeader, "lease")
			headers.Set(proxyCapabilityHeader, "capability")
			headers.Set(proxyPurposeHeader, "mailbox")
		}},
		{name: "blank stream protocol", prepare: func(headers http.Header) {
			headers.Set(proxyStreamProtocolHeader, " ")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/test", nil)
			test.prepare(request.Header)
			recorder := httptest.NewRecorder()
			node.handleProxyRequest(recorder, request)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status=%d, want 400", recorder.Code)
			}
		})
	}
}

func TestLegacyMainNASProxyRejectsUnknownStreamProtocol(t *testing.T) {
	node := NewMobileNode()
	request := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/test", nil)
	request.Header.Set(proxyStreamProtocolHeader, "/arbitrary")
	recorder := httptest.NewRecorder()
	node.handleProxyRequest(recorder, request)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("legacy arbitrary protocol status=%d, want 403", recorder.Code)
	}
}

func TestStopDrainsTargetAwareProxyBeforeClosingRegistry(t *testing.T) {
	targetHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer targetHost.Close()
	requestStarted := make(chan struct{})
	allowResponse := make(chan struct{})
	targetHost.SetStreamHandler(protocol.ID("/wxb_http"), func(stream network.Stream) {
		defer stream.Close()
		request, readErr := http.ReadRequest(bufio.NewReader(stream))
		if readErr != nil {
			return
		}
		_ = request.Body.Close()
		close(requestStarted)
		<-allowResponse
		body := "drained"
		_ = (&http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Proto:      "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
			Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)),
		}).Write(stream)
	})

	clientHost := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, clientHost, targetHost)
	runtime := newIdentifyHostRuntimeForTest(t, clientHost)
	node := NewMobileNode()
	nodeCtx, cancelNode := context.WithCancel(context.Background())
	node.mu.Lock()
	node.h = clientHost
	node.ctx = nodeCtx
	node.cancel = cancelNode
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()
	t.Cleanup(func() { _ = node.DisposeWithResult() })

	lease, err := node.AcquirePeerConnectionV1(targetHost.ID().String(), "mailbox", "stop-drain")
	if err != nil {
		t.Fatal(err)
	}
	proxyPort, err := node.StartProxy(0)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodGet, "http://127.0.0.1:"+strconv.Itoa(proxyPort)+"/mailbox/sync", nil)
	if err != nil {
		t.Fatal(err)
	}
	setTargetAwareProxyHeaders(request.Header, lease)
	request.Header.Set(proxyStreamProtocolHeader, "/wxb_http")
	requestDone := make(chan error, 1)
	go func() {
		response, requestErr := (&http.Client{Timeout: 5 * time.Second}).Do(request)
		if requestErr != nil {
			requestDone <- requestErr
			return
		}
		_, requestErr = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		requestDone <- requestErr
	}()
	select {
	case <-requestStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("target-aware proxy request did not start")
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- node.stopWithContext(context.Background()) }()
	waitForNodeHostStopping(t, node)
	runtime.registry.mu.Lock()
	registryClosed := runtime.registry.closed
	state := runtime.registry.peers[targetHost.ID()]
	permitCount := 0
	if state != nil {
		permitCount = state.inFlightPermits
	}
	runtime.registry.mu.Unlock()
	if registryClosed || permitCount != 1 {
		t.Fatalf("Stop closed Registry before proxy drain: closed=%t permits=%d", registryClosed, permitCount)
	}
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before proxy request drain: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(allowResponse)
	if err := <-requestDone; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not finish after proxy request drained")
	}
}

func waitForNodeHostStopping(t *testing.T, node *MobileNode) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		node.mu.RLock()
		stopping := node.hostStopping
		node.mu.RUnlock()
		if stopping {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("node did not enter hostStopping")
}

func targetAwareProxyTestAddr(t *testing.T) ma.Multiaddr {
	t.Helper()
	addr, err := ma.NewMultiaddr("/ip4/127.0.0.1/tcp/4001")
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func proxyTestDialSet(t *testing.T, target peer.ID, now time.Time) resolvedDialSet {
	t.Helper()
	return resolvedDialSet{
		peerID: target,
		candidates: []resolvedDialCandidate{{
			addr: targetAwareProxyTestAddr(t), source: peerAddressSourceDirectory, expiresAt: now.Add(time.Minute),
		}},
	}
}

type multiTargetRegistryResolver struct {
	sets map[peer.ID]resolvedDialSet
}

func (r *multiTargetRegistryResolver) resolve(_ context.Context, target peer.ID) (resolvedDialSet, error) {
	dialSet, ok := r.sets[target]
	if !ok {
		return resolvedDialSet{}, errPeerResolverPeerNotFound
	}
	return dialSet, nil
}

func setTargetAwareProxyHeaders(headers http.Header, lease *PeerConnectionLeaseV1) {
	headers.Set(proxyTargetPeerIDHeader, lease.TargetPeerID)
	headers.Set(proxyLeaseIDHeader, lease.LeaseID)
	headers.Set(proxyCapabilityHeader, lease.ProxyCapability)
	headers.Set(proxyPurposeHeader, lease.Purpose)
}
