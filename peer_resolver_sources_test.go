package nasapp

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestDirectoryResolverSourceVerifiesRawEnvelopeBeforeBuildingRecord(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	raw := []byte("signed-directory-envelope")
	transport := &fakeDirectoryEnvelopeTransport{envelope: raw}
	verifier := &fakeDirectoryEnvelopeVerifier{record: verifiedDirectoryEnvelope{
		peerID:             target,
		addrs:              []ma.Multiaddr{ma.StringCast("/ip4/192.0.2.110/tcp/4001")},
		targetNetworkEpoch: 3,
		recordVersion:      4,
		issuedAt:           now,
		expiresAt:          now.Add(5 * time.Minute),
	}}
	source, err := newDirectoryResolverSource(transport, verifier)
	if err != nil {
		t.Fatal(err)
	}

	resolved, err := source.resolve(context.Background(), target, peerResolverSourceQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if verifier.calls != 1 || string(verifier.gotEnvelope) != string(raw) || verifier.gotTarget != target {
		t.Fatalf("verifier calls=%d target=%s envelope=%q", verifier.calls, verifier.gotTarget, verifier.gotEnvelope)
	}
	record := resolved.record
	if record.source != peerAddressSourceDirectory || record.peerID != target || record.integrity != directoryRecordIntegrityVerified {
		t.Fatalf("directory record = %+v", record)
	}
}

func TestDirectoryResolverSourceRejectsOversizedAndUnverifiedEnvelope(t *testing.T) {
	target := newTestPeerID(t)
	transport := &fakeDirectoryEnvelopeTransport{envelope: make([]byte, maxDirectoryEnvelopeBytes+1)}
	verifier := &fakeDirectoryEnvelopeVerifier{}
	source, err := newDirectoryResolverSource(transport, verifier)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.resolve(context.Background(), target, peerResolverSourceQuery{}); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("oversized envelope error = %v", err)
	}
	if verifier.calls != 0 {
		t.Fatalf("verifier called for oversized envelope: %d", verifier.calls)
	}

	transport.envelope = []byte("bad-signature")
	verifier.err = errors.New("signature mismatch")
	if _, err := source.resolve(context.Background(), target, peerResolverSourceQuery{}); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("unverified envelope error = %v", err)
	}
}

func TestIdentifyResolverSourceRequiresCurrentRoundSnapshot(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	round := identifyObservationRound{hostInstanceID: "host-a", networkRound: 7}
	client := &fakeIdentifyFreshSnapshotClient{round: round, connectionCurrent: true, snapshot: identifyPeerSnapshot{
		peerID:         target,
		addrs:          []ma.Multiaddr{ma.StringCast("/ip4/198.51.100.110/tcp/4001")},
		hostInstanceID: "host-a",
		networkRound:   7,
		connectionID:   "conn-a",
		authenticated:  true,
		observedAt:     now,
		expiresAt:      now.Add(2 * time.Minute),
	}}
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := source.resolve(context.Background(), target, peerResolverSourceQuery{observationEpoch: 17, sourceVersion: 9})
	if err != nil {
		t.Fatal(err)
	}
	record := resolved.record
	if record.source != peerAddressSourceIdentify || record.resolverEpoch != 17 || record.sourceVersion != 9 {
		t.Fatalf("identify record = %+v", record)
	}

	client.afterRound = identifyObservationRound{hostInstanceID: "host-a", networkRound: 8}
	if _, err := source.resolve(context.Background(), target, peerResolverSourceQuery{observationEpoch: 7, sourceVersion: 10}); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("network round changed during identify = %v", err)
	}
}

func TestIdentifyResolverSourceRejectsPeerMismatchAndReaderFailure(t *testing.T) {
	target := newTestPeerID(t)
	other := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	client := &fakeIdentifyFreshSnapshotClient{
		round: identifyObservationRound{hostInstanceID: "host-a", networkRound: 1},
		snapshot: identifyPeerSnapshot{
			peerID:         other,
			addrs:          []ma.Multiaddr{ma.StringCast("/ip4/198.51.100.111/tcp/4001")},
			hostInstanceID: "host-a",
			networkRound:   1,
			observedAt:     now,
			expiresAt:      now.Add(time.Minute),
		},
	}
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	query := peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1}
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("identify peer mismatch error = %v", err)
	}
	client.err = errors.New("fresh identify unavailable")
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("identify reader error = %v", err)
	}
}

func TestIdentifyResolverSourceRequiresAuthenticatedCurrentConnection(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	client := &fakeIdentifyFreshSnapshotClient{
		round:             identifyObservationRound{hostInstanceID: "host-a", networkRound: 2},
		connectionCurrent: true,
		snapshot: identifyPeerSnapshot{
			peerID:         target,
			addrs:          []ma.Multiaddr{ma.StringCast("/ip4/198.51.100.112/tcp/4001")},
			hostInstanceID: "host-a",
			networkRound:   2,
			connectionID:   "conn-a",
			authenticated:  false,
			observedAt:     now,
			expiresAt:      now.Add(time.Minute),
		},
	}
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	query := peerResolverSourceQuery{observationEpoch: 8, sourceVersion: 1}
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("unauthenticated identify snapshot = %v", err)
	}

	client.snapshot.authenticated = true
	client.connectionCurrent = false
	resolved, err := source.resolve(context.Background(), target, query)
	if err != nil {
		t.Fatal(err)
	}
	if err := resolved.identifyScope.run(context.Background(), func() error { return nil }); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("replaced identify connection = %v", err)
	}
}

func TestResolverSourceConstructorsRejectTypedNilDependencies(t *testing.T) {
	var directoryTransport *fakeDirectoryEnvelopeTransport
	if _, err := newDirectoryResolverSource(directoryTransport, &fakeDirectoryEnvelopeVerifier{}); err == nil {
		t.Fatal("typed-nil directory transport accepted")
	}
	var identifyClient *fakeIdentifyFreshSnapshotClient
	if _, err := newIdentifyResolverSource(identifyClient); err == nil {
		t.Fatal("typed-nil identify client accepted")
	}
	var dhtFinder *fakeDHTProviderFinder
	if _, err := newDHTResolverSource(dhtFinder, time.Now, time.Minute); err == nil {
		t.Fatal("typed-nil DHT finder accepted")
	}
}

func TestDHTResolverSourceAggregatesExactTargetProviderBatch(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	finder := &fakeDHTProviderFinder{complete: true, providers: []peer.AddrInfo{
		{ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.110/tcp/4001")}},
		{ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.111/udp/4001/quic-v1")}},
	}}
	source, err := newDHTResolverSource(finder, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := source.resolve(context.Background(), target, peerResolverSourceQuery{observationEpoch: 5, sourceVersion: 6})
	if err != nil {
		t.Fatal(err)
	}
	record := resolved.record
	if record.source != peerAddressSourceDHT || record.resolverEpoch != 5 || record.sourceVersion != 6 || len(record.addrs) != 2 {
		t.Fatalf("DHT record = %+v", record)
	}
}

func TestDHTResolverSourceRejectsMismatchedOrUnboundedProviderBatch(t *testing.T) {
	target := newTestPeerID(t)
	other := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	finder := &fakeDHTProviderFinder{complete: true, providers: []peer.AddrInfo{{ID: other, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.112/tcp/4001")}}}}
	source, err := newDHTResolverSource(finder, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	query := peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1}
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("mismatched provider error = %v", err)
	}

	finder.providers = make([]peer.AddrInfo, maxDHTProviderResults+1)
	for index := range finder.providers {
		finder.providers[index] = peer.AddrInfo{ID: target, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.113/tcp/4001")}}
	}
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("unbounded provider batch error = %v", err)
	}
}

func TestDHTResolverSourceMapsEmptyAndOperationalFailure(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	finder := &fakeDHTProviderFinder{complete: true}
	source, err := newDHTResolverSource(finder, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	query := peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1}
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceNotFound) {
		t.Fatalf("empty provider result = %v", err)
	}
	finder.err = errors.New("bootstrap unavailable")
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceUnavailable) {
		t.Fatalf("DHT operational failure = %v", err)
	}
}

func TestDHTResolverSourceRejectsIncompleteAndOversizedAddressBatch(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	finder := &fakeDHTProviderFinder{
		complete: false,
		providers: []peer.AddrInfo{{
			ID:    target,
			Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.114/tcp/4001")},
		}},
	}
	source, err := newDHTResolverSource(finder, func() time.Time { return now }, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	query := peerResolverSourceQuery{observationEpoch: 1, sourceVersion: 1}
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("incomplete provider batch = %v", err)
	}

	addrs := make([]ma.Multiaddr, maxResolvedPeerRecordRawAddresses+1)
	for index := range addrs {
		addrs[index] = ma.StringCast("/ip4/203.0.113.115/tcp/4001")
	}
	finder.complete = true
	finder.providers = []peer.AddrInfo{{ID: target, Addrs: addrs}}
	if _, err := source.resolve(context.Background(), target, query); !errors.Is(err, errPeerResolverSourceInvalid) {
		t.Fatalf("oversized provider address batch = %v", err)
	}
}

func TestIdentifyResolverSourceCommitsOnlyWhileConnectionAndRoundAreCurrent(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	client := &fakeIdentifyFreshSnapshotClient{
		round: identifyObservationRound{hostInstanceID: "host-a", networkRound: 3},
		snapshot: identifyPeerSnapshot{
			peerID:         target,
			addrs:          []ma.Multiaddr{ma.StringCast("/ip4/198.51.100.113/tcp/4001")},
			hostInstanceID: "host-a",
			networkRound:   3,
			connectionID:   "conn-a",
			authenticated:  true,
			observedAt:     now,
			expiresAt:      now.Add(time.Minute),
		},
		connectionCurrent: false,
	}
	identify, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), identify)
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverDiscoveryUnavailable) {
		t.Fatalf("stale connection commit = %v", err)
	}
	client.connectionCurrent = true
	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 {
		t.Fatalf("current connection commit = %+v, %v", result, err)
	}
	if client.scopeRequests != 2 {
		t.Fatalf("identify scopes requested=%d", client.scopeRequests)
	}
}

func TestIdentifyResolverCommitScopeUsesBoundedContext(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	client := &fakeIdentifyFreshSnapshotClient{
		round: identifyObservationRound{hostInstanceID: "host-a", networkRound: 4},
		snapshot: identifyPeerSnapshot{
			peerID:         target,
			addrs:          []ma.Multiaddr{ma.StringCast("/ip4/198.51.100.114/tcp/4001")},
			hostInstanceID: "host-a",
			networkRound:   4,
			connectionID:   "conn-a",
			authenticated:  true,
			observedAt:     now,
			expiresAt:      now.Add(time.Minute),
		},
		connectionCurrent: true,
		scopeRequested:    make(chan struct{}, 1),
	}
	client.ensureRoundState(client.round)
	client.roundState.mu.Lock()
	identify, err := newIdentifyResolverSource(client)
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones:    newFakePeerRecordTombstoneRepository(),
		sources:       []peerResolverSource{identify},
		now:           func() time.Time { return now },
		sourceTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := resolver.resolve(context.Background(), target)
		result <- err
	}()
	<-client.scopeRequested
	deadline := time.Now().Add(time.Second)
	for client.scopeConsumed == nil || !client.scopeConsumed.Load() {
		if time.Now().After(deadline) {
			client.roundState.mu.Unlock()
			t.Fatal("identify scope did not enter run")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(40 * time.Millisecond)
	client.roundState.mu.Unlock()
	if err := <-result; !errors.Is(err, errPeerResolverDiscoveryUnavailable) {
		t.Fatalf("bounded identify scope = %v", err)
	}
}

type fakeDirectoryEnvelopeTransport struct {
	envelope []byte
	err      error
}

func (f *fakeDirectoryEnvelopeTransport) fetch(context.Context, peer.ID) ([]byte, error) {
	return append([]byte(nil), f.envelope...), f.err
}

type fakeDirectoryEnvelopeVerifier struct {
	record      verifiedDirectoryEnvelope
	err         error
	calls       int
	gotTarget   peer.ID
	gotEnvelope []byte
}

func (f *fakeDirectoryEnvelopeVerifier) verify(target peer.ID, envelope []byte) (verifiedDirectoryEnvelope, error) {
	f.calls++
	f.gotTarget = target
	f.gotEnvelope = append([]byte(nil), envelope...)
	return f.record, f.err
}

type fakeIdentifyFreshSnapshotClient struct {
	round             identifyObservationRound
	afterRound        identifyObservationRound
	snapshot          identifyPeerSnapshot
	err               error
	freshCalled       bool
	connectionCurrent bool
	roundState        *identifyNetworkRoundState
	connectionState   *identifyConnectionState
	scopeErr          error
	scopeRequests     int
	scopeRequested    chan struct{}
	scopeConsumed     *atomic.Bool
}

func (f *fakeIdentifyFreshSnapshotClient) currentRound() identifyObservationRound {
	if f.freshCalled {
		f.freshCalled = false
		if f.afterRound != (identifyObservationRound{}) {
			return f.afterRound
		}
	}
	return f.round
}

func (f *fakeIdentifyFreshSnapshotClient) fresh(context.Context, peer.ID, identifyObservationRound) (identifyPeerSnapshot, error) {
	f.freshCalled = true
	return f.snapshot, f.err
}

func (f *fakeIdentifyFreshSnapshotClient) commitScope(target peer.ID, connectionID string, round identifyObservationRound) (identifyCommitScope, error) {
	f.scopeRequests++
	if f.scopeErr != nil {
		return identifyCommitScope{}, f.scopeErr
	}
	f.ensureRoundState(round)
	if f.connectionState == nil {
		f.connectionState = &identifyConnectionState{}
	}
	current := peerIdentityConnection{target: target, connectionID: connectionID}
	if !f.connectionCurrent {
		current.connectionID += "-replaced"
	}
	if err := f.connectionState.replace(current); err != nil {
		return identifyCommitScope{}, err
	}
	scope, err := newIdentifyCommitScope(
		f.roundState,
		round,
		f.connectionState,
		peerIdentityConnection{target: target, connectionID: connectionID},
	)
	if err != nil {
		return identifyCommitScope{}, err
	}
	f.scopeConsumed = scope.consumed
	if f.scopeRequested != nil {
		select {
		case f.scopeRequested <- struct{}{}:
		default:
		}
	}
	return scope, nil
}

func (f *fakeIdentifyFreshSnapshotClient) ensureRoundState(round identifyObservationRound) {
	if f.roundState != nil {
		return
	}
	f.roundState = &identifyNetworkRoundState{}
	f.roundState.initialize()
	f.roundState.mu.Lock()
	f.roundState.round = round
	f.roundState.mu.Unlock()
}

type fakeDHTProviderFinder struct {
	providers []peer.AddrInfo
	complete  bool
	err       error
}

func (f *fakeDHTProviderFinder) findProviders(context.Context, peer.ID) (dhtProviderBatch, error) {
	return dhtProviderBatch{providers: f.providers, complete: f.complete}, f.err
}
