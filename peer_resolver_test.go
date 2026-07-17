package nasapp

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestPeerResolverUsesDirectoryBeforeFallbackSources(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.10/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	store := newFakePeerRecordTombstoneRepository()
	resolver := mustPeerResolver(t, now, store, dht, directory)

	result, err := resolver.resolve(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if directory.callCount() != 1 || dht.callCount() != 0 {
		t.Fatalf("source calls directory=%d dht=%d", directory.callCount(), dht.callCount())
	}
	if len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceDirectory {
		t.Fatalf("directory result = %+v", result.dialSet.candidates)
	}
	if store.saveCount() != 1 {
		t.Fatalf("tombstone saves = %d, want 1", store.saveCount())
	}

	cached, err := resolver.resolve(context.Background(), target)
	if err != nil || !cached.cacheHit || directory.callCount() != 1 {
		t.Fatalf("cached resolve = hit %t, calls %d, err %v", cached.cacheHit, directory.callCount(), err)
	}
}

func TestPeerResolverRejectsTypedNilSource(t *testing.T) {
	var source *fakePeerResolverSource
	if _, err := newPeerResolver(peerResolverConfig{
		tombstones: newFakePeerRecordTombstoneRepository(),
		sources:    []peerResolverSource{source},
		now:        time.Now,
	}); err == nil {
		t.Fatal("typed-nil resolver source accepted")
	}
}

func TestPeerResolverRejectsTypedNilTombstoneRepository(t *testing.T) {
	var store *fakePeerRecordTombstoneRepository
	if _, err := newPeerResolver(peerResolverConfig{
		tombstones: store,
		sources:    []peerResolverSource{fakeResolverErrorSource(peerAddressSourceDirectory, errPeerResolverSourceNotFound)},
		now:        time.Now,
	}); err == nil {
		t.Fatal("typed-nil tombstone repository accepted")
	}
}

func TestPeerResolverFallsBackToDHTAfterDirectoryAndIdentifyUnavailable(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := fakeResolverErrorSource(peerAddressSourceDirectory, errPeerResolverSourceUnavailable)
	identify := fakeResolverErrorSource(peerAddressSourceIdentify, errPeerResolverSourceNotFound)
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(
			t,
			got,
			got,
			"/ip4/203.0.113.10/tcp/4001",
			peerAddressSourceDHT,
			query.observationEpoch,
			query.sourceVersion,
			now,
			now.Add(time.Minute),
		), nil
	}
	legacy := &fakePeerResolverSource{source: peerAddressSourceLegacy}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), legacy, dht, identify, directory)

	result, err := resolver.resolve(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if directory.callCount() != 1 || identify.callCount() != 1 || dht.callCount() != 1 || legacy.callCount() != 0 {
		t.Fatalf("source calls directory=%d identify=%d dht=%d legacy=%d", directory.callCount(), identify.callCount(), dht.callCount(), legacy.callCount())
	}
	if len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("DHT fallback result = %+v", result.dialSet.candidates)
	}
}

func TestPeerResolverDistinguishesNotFoundFromUnavailable(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	tests := []struct {
		name      string
		directory error
		wantError error
	}{
		{name: "all sources not found", directory: errPeerResolverSourceNotFound, wantError: errPeerResolverPeerNotFound},
		{name: "one source unavailable", directory: errPeerResolverSourceUnavailable, wantError: errPeerResolverDiscoveryUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resolver := mustPeerResolver(
				t,
				now,
				newFakePeerRecordTombstoneRepository(),
				fakeResolverErrorSource(peerAddressSourceLegacy, errPeerResolverSourceNotFound),
				fakeResolverErrorSource(peerAddressSourceDHT, errPeerResolverSourceNotFound),
				fakeResolverErrorSource(peerAddressSourceIdentify, errPeerResolverSourceNotFound),
				fakeResolverErrorSource(peerAddressSourceDirectory, tt.directory),
			)
			result, err := resolver.resolve(context.Background(), target)
			if !errors.Is(err, tt.wantError) {
				t.Fatalf("resolve error = %v, want %v", err, tt.wantError)
			}
			if len(result.attempts) != 4 {
				t.Fatalf("source diagnostics = %+v, want 4 attempts", result.attempts)
			}
		})
	}
}

func TestPeerResolverRejectsInvalidAuthorityWithoutFallback(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(
			t,
			got,
			got,
			"/ip4/203.0.113.20/tcp/4001",
			peerAddressSourceDHT,
			query.observationEpoch,
			query.sourceVersion,
			now,
			now.Add(time.Minute),
		), nil
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory, dht)

	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverAuthorityRejected) {
		t.Fatalf("authority error = %v", err)
	}
	if dht.callCount() != 0 {
		t.Fatalf("DHT called after authority rejection: %d", dht.callCount())
	}
}

func TestPeerResolverClassifiesAdapterInvalidDataWithoutOperationalFallback(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)

	directory := fakeResolverErrorSource(peerAddressSourceDirectory, errors.Join(errPeerResolverSourceInvalid, errPeerResolverSourceNotFound))
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory, dht)
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverAuthorityRejected) {
		t.Fatalf("invalid directory error = %v", err)
	}
	if dht.callCount() != 0 {
		t.Fatalf("DHT called after invalid authority: %d", dht.callCount())
	}

	dht = fakeResolverErrorSource(peerAddressSourceDHT, errors.Join(errPeerResolverSourceInvalid, errPeerResolverSourceNotFound))
	legacy := fakeResolverErrorSource(peerAddressSourceLegacy, errPeerResolverSourceNotFound)
	resolver = mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), dht, legacy)
	result, err := resolver.resolve(context.Background(), target)
	if !errors.Is(err, errPeerResolverInvalidDiscovery) {
		t.Fatalf("invalid low-trust source error = %v", err)
	}
	if len(result.attempts) != 2 || result.attempts[0].status != peerResolutionSourceRejected {
		t.Fatalf("invalid source diagnostics = %+v", result.attempts)
	}
}

func TestPeerResolverKeepsInvalidAuthorityPriorityAtSourceDeadline(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(ctx context.Context, _ peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		<-ctx.Done()
		return ResolvedPeerRecord{}, errPeerResolverSourceInvalid
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones:    newFakePeerRecordTombstoneRepository(),
		sources:       []peerResolverSource{directory, dht},
		now:           func() time.Time { return now },
		sourceTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverAuthorityRejected) {
		t.Fatalf("deadline plus invalid authority = %v", err)
	}
	if dht.callCount() != 0 {
		t.Fatalf("DHT called after deadline plus invalid authority: %d", dht.callCount())
	}
}

func TestPeerResolverRejectsIdentifyScopeFromNonIdentifySource(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.99/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}
	directory.identifyScope = mustIdentifyCommitScopeForTest(t, target)
	store := newFakePeerRecordTombstoneRepository()
	resolver := mustPeerResolver(t, now, store, directory)
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverAuthorityRejected) {
		t.Fatalf("directory identify scope error = %v", err)
	}
	if store.saveCount() != 0 {
		t.Fatalf("directory with illegal lease persisted %d times", store.saveCount())
	}
}

func TestPeerResolverRejectsIdentifyResultWithoutCommitScope(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	identify := &fakePeerResolverSource{source: peerAddressSourceIdentify}
	identify.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/198.51.100.116/tcp/4001", peerAddressSourceIdentify, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), identify)
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverInvalidDiscovery) {
		t.Fatalf("identify without commit scope = %v", err)
	}
}

func TestPeerResolverAcceptsIdentifyOnlyInsideCurrentCommitScope(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	identify := &fakePeerResolverSource{source: peerAddressSourceIdentify}
	identify.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/198.51.100.115/tcp/4001", peerAddressSourceIdentify, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	identify.identifyScope = mustIdentifyCommitScopeForTest(t, target)
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), identify)
	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceIdentify {
		t.Fatalf("scoped identify result = %+v, %v", result, err)
	}
}

func TestPeerResolverRejectsStaleIdentifyCommitScope(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	var rounds identifyNetworkRoundState
	round, _ := rounds.start("host-a")
	connections := &identifyConnectionState{}
	connection := peerIdentityConnection{target: target, connectionID: "conn-a"}
	if err := connections.replace(connection); err != nil {
		t.Fatal(err)
	}
	scope, err := newIdentifyCommitScope(&rounds, round, connections, connection)
	if err != nil {
		t.Fatal(err)
	}
	transition, _ := rounds.beginTransition(context.Background(), "host-a")
	if err := rounds.awaitTransition(context.Background(), transition); err != nil {
		t.Fatal(err)
	}
	if err := rounds.finishTransition(transition); err != nil {
		t.Fatal(err)
	}
	identify := &fakePeerResolverSource{source: peerAddressSourceIdentify, identifyScope: &scope}
	identify.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/198.51.100.117/tcp/4001", peerAddressSourceIdentify, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), identify)
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverDiscoveryUnavailable) {
		t.Fatalf("stale identify scope = %v", err)
	}
}

func TestPeerResolverIdentifyCommitResultWinsCancellationAfterCommitStarts(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	ctx, cancel := context.WithCancel(context.Background())
	nowCalls := 0
	identify := &fakePeerResolverSource{source: peerAddressSourceIdentify, identifyScope: mustIdentifyCommitScopeForTest(t, target)}
	identify.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/198.51.100.118/tcp/4001", peerAddressSourceIdentify, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones: newFakePeerRecordTombstoneRepository(),
		sources:    []peerResolverSource{identify},
		now: func() time.Time {
			nowCalls++
			// resolveOnce reads time for cache lookup, then again inside accept.
			if nowCalls == 2 {
				cancel()
			}
			return now
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	state := &peerResolverPeerState{sourceVersions: make(map[peerAddressSource]uint64)}
	result, err := resolver.resolveOnce(ctx, target, state, &peerResolverCall{identifyGeneration: resolver.identifyGeneration})
	if err != nil || len(result.dialSet.candidates) != 1 {
		t.Fatalf("committed identify result = %+v, %v", result, err)
	}
}

func TestPeerResolverInvalidateIdentifyRemovesCacheAndForcesFreshResolution(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	scopeFactory := newIdentifyScopeFactoryForTest(t, target)
	allowRecord := true
	identify := &fakePeerResolverSource{source: peerAddressSourceIdentify}
	identify.resultFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (peerResolverSourceResult, error) {
		if !allowRecord {
			return peerResolverSourceResult{}, errPeerResolverSourceNotFound
		}
		return peerResolverSourceResult{
			record:        mustObservedRecord(t, got, got, "/ip4/198.51.100.119/tcp/4001", peerAddressSourceIdentify, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)),
			identifyScope: scopeFactory(),
		}, nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), identify)
	if result, err := resolver.resolve(context.Background(), target); err != nil || len(result.dialSet.candidates) != 1 {
		t.Fatalf("initial Identify resolve = %+v, %v", result, err)
	}
	allowRecord = false
	removed, err := resolver.invalidateIdentifyCandidates()
	if err != nil || removed != 1 {
		t.Fatalf("invalidate Identify removed=%d err=%v", removed, err)
	}
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverPeerNotFound) {
		t.Fatalf("resolve after invalidation = %v", err)
	}
	if identify.callCount() != 2 {
		t.Fatalf("Identify calls after invalidation = %d", identify.callCount())
	}
}

func TestPeerResolverInvalidateDoesNotDetachOrAcceptOldInflightIdentify(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	scopeFactory := newIdentifyScopeFactoryForTest(t, target)
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	identify := &fakePeerResolverSource{source: peerAddressSourceIdentify}
	identify.resultFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (peerResolverSourceResult, error) {
		if identify.callCount() == 1 {
			close(firstEntered)
			<-releaseFirst // Deliberately ignore cancellation like an uncooperative adapter.
			return peerResolverSourceResult{
				record:        mustObservedRecord(t, got, got, "/ip4/198.51.100.120/tcp/4001", peerAddressSourceIdentify, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)),
				identifyScope: scopeFactory(),
			}, nil
		}
		return peerResolverSourceResult{}, errPeerResolverSourceNotFound
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), identify)
	result := make(chan error, 1)
	go func() {
		_, err := resolver.resolve(context.Background(), target)
		result <- err
	}()
	<-firstEntered
	resolver.mu.Lock()
	state := resolver.peers[target]
	resolver.mu.Unlock()
	state.mu.Lock()
	oldCall := state.inflight
	state.mu.Unlock()
	if oldCall == nil {
		t.Fatal("missing old inflight call")
	}
	if _, err := resolver.invalidateIdentifyCandidates(); err != nil {
		t.Fatal(err)
	}
	state.mu.Lock()
	stillAttached := state.inflight == oldCall
	abandoned := oldCall.abandoned
	state.mu.Unlock()
	if !stillAttached || !abandoned {
		t.Fatalf("invalidate detached=%v abandoned=%v", !stillAttached, abandoned)
	}
	close(releaseFirst)
	if err := <-result; !errors.Is(err, errPeerResolverPeerNotFound) {
		t.Fatalf("old inflight result = %v", err)
	}
	if identify.callCount() != 2 {
		t.Fatalf("Identify calls after old inflight = %d", identify.callCount())
	}
	if got := state.records.acceptedDialSet(now); len(got.candidates) != 0 {
		t.Fatalf("old inflight refilled Identify cache: %+v", got.candidates)
	}
}

func TestPeerResolverWaiterRejectsCompletedResultAfterIdentifyInvalidation(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	resolver := &peerResolver{
		identifyGeneration: 1,
		peers:              make(map[peer.ID]*peerResolverPeerState),
	}
	state := &peerResolverPeerState{
		initialized:    true,
		records:        newPeerRecordSet(target),
		sourceVersions: make(map[peerAddressSource]uint64),
	}
	resolver.peers[target] = state
	call := &peerResolverCall{
		done:               make(chan struct{}),
		identifyGeneration: 1,
		result: peerResolution{
			dialSet: resolvedDialSet{
				peerID: target,
				candidates: []resolvedDialCandidate{{
					addr:      ma.StringCast("/ip4/198.51.100.121/tcp/4001"),
					source:    peerAddressSourceIdentify,
					expiresAt: now.Add(time.Minute),
				}},
			},
		},
	}
	close(call.done)
	if _, err := resolver.invalidateIdentifyCandidates(); err != nil {
		t.Fatal(err)
	}
	_, _, abandoned := waitForPeerResolverCall(context.Background(), resolver, state, call)
	if !abandoned {
		t.Fatal("completed pre-invalidation Identify result reached waiter")
	}
}

func TestPeerResolverIdentifyGenerationOverflowStaysFailClosed(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	identify := &fakePeerResolverSource{source: peerAddressSourceIdentify}
	scopeFactory := newIdentifyScopeFactoryForTest(t, target)
	identify.resultFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (peerResolverSourceResult, error) {
		return peerResolverSourceResult{
			record:        mustObservedRecord(t, got, got, "/ip4/198.51.100.122/tcp/4001", peerAddressSourceIdentify, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)),
			identifyScope: scopeFactory(),
		}, nil
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/203.0.113.122/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), identify, dht)
	resolver.mu.Lock()
	resolver.identifyGeneration = math.MaxUint64
	resolver.mu.Unlock()
	if _, err := resolver.invalidateIdentifyCandidates(); !errors.Is(err, errPeerResolverIdentifyGenerationOverflow) {
		t.Fatalf("overflow invalidation = %v", err)
	}
	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("poisoned Identify DHT fallback = %+v, %v", result, err)
	}
	if _, err := resolver.invalidateIdentifyCandidates(); !errors.Is(err, errPeerResolverIdentifyGenerationOverflow) {
		t.Fatalf("repeated overflow invalidation = %v", err)
	}
	resolver.mu.Lock()
	gotGeneration := resolver.identifyGeneration
	poisoned := resolver.identifyPoisoned
	resolver.mu.Unlock()
	if gotGeneration != math.MaxUint64 || !poisoned {
		t.Fatalf("overflow state generation=%d poisoned=%v", gotGeneration, poisoned)
	}
	result, err = resolver.resolve(context.Background(), target)
	if err != nil || !result.cacheHit || result.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("DHT cache after repeated poison invalidation = %+v, %v", result, err)
	}
	if dht.callCount() != 1 {
		t.Fatalf("repeated poison invalidation restarted DHT: %d", dht.callCount())
	}
}

func TestPeerResolverIdentifyInvalidationPreservesDHTCache(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/203.0.113.123/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), dht)
	if _, err := resolver.resolve(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	if removed, err := resolver.invalidateIdentifyCandidates(); err != nil || removed != 0 {
		t.Fatalf("DHT-only invalidation removed=%d err=%v", removed, err)
	}
	result, err := resolver.resolve(context.Background(), target)
	if err != nil || !result.cacheHit || len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("DHT cache after Identify invalidation = %+v, %v", result, err)
	}
	if dht.callCount() != 1 {
		t.Fatalf("DHT source called again after Identify invalidation: %d", dht.callCount())
	}
}

func TestPeerResolverIdentifyGenerationReachesMaxBeforePoison(t *testing.T) {
	resolver := &peerResolver{
		identifyGeneration: math.MaxUint64 - 1,
		peers:              make(map[peer.ID]*peerResolverPeerState),
	}
	if _, err := resolver.invalidateIdentifyCandidates(); err != nil {
		t.Fatalf("advance to max = %v", err)
	}
	resolver.mu.Lock()
	atMax := resolver.identifyGeneration == math.MaxUint64 && !resolver.identifyPoisoned
	resolver.mu.Unlock()
	if !atMax {
		t.Fatal("generation poisoned before exhausting MaxUint64")
	}
	if _, err := resolver.invalidateIdentifyCandidates(); !errors.Is(err, errPeerResolverIdentifyGenerationOverflow) {
		t.Fatalf("poison after max = %v", err)
	}
}

func TestPeerResolverRepeatedPoisonInvalidationDoesNotCancelNewDHTInflight(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	dhtEntered := make(chan struct{})
	releaseDHT := make(chan struct{})
	dhtContextCanceled := make(chan struct{}, 1)
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(ctx context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		close(dhtEntered)
		select {
		case <-ctx.Done():
			dhtContextCanceled <- struct{}{}
			return ResolvedPeerRecord{}, ctx.Err()
		case <-releaseDHT:
			return mustObservedRecord(t, got, got, "/ip4/203.0.113.124/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
		}
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), dht)
	resolver.mu.Lock()
	resolver.identifyGeneration = math.MaxUint64
	resolver.mu.Unlock()
	if _, err := resolver.invalidateIdentifyCandidates(); !errors.Is(err, errPeerResolverIdentifyGenerationOverflow) {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := resolver.resolve(context.Background(), target)
		result <- err
	}()
	<-dhtEntered
	if _, err := resolver.invalidateIdentifyCandidates(); !errors.Is(err, errPeerResolverIdentifyGenerationOverflow) {
		t.Fatal(err)
	}
	resolver.mu.Lock()
	state := resolver.peers[target]
	resolver.mu.Unlock()
	state.mu.Lock()
	abandoned := state.inflight == nil || state.inflight.abandoned
	state.mu.Unlock()
	if abandoned {
		t.Fatal("repeated poison invalidation abandoned new DHT call")
	}
	select {
	case <-dhtContextCanceled:
		t.Fatal("repeated poison invalidation canceled DHT context")
	default:
	}
	close(releaseDHT)
	if err := <-result; err != nil {
		t.Fatalf("DHT inflight after repeated poison = %v", err)
	}
}

func TestPeerResolverFailsClosedOnTombstoneLoadAndSaveErrors(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.20/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}

	loadStore := newFakePeerRecordTombstoneRepository()
	loadStore.loadErr = errors.New("corrupt tombstone")
	loadResolver := mustPeerResolver(t, now, loadStore, directory)
	if _, err := loadResolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverPersistenceUnavailable) {
		t.Fatalf("load failure = %v", err)
	}
	if directory.callCount() != 0 {
		t.Fatalf("directory called after tombstone load failure: %d", directory.callCount())
	}

	saveStore := newFakePeerRecordTombstoneRepository()
	saveStore.saveErr = errors.New("disk full")
	saveResolver := mustPeerResolver(t, now, saveStore, directory)
	if _, err := saveResolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverPersistenceUnavailable) {
		t.Fatalf("save failure = %v", err)
	}
	saveStore.saveErr = nil
	result, err := saveResolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 || saveStore.saveCount() != 2 {
		t.Fatalf("save recovery = candidates %d saves %d err %v", len(result.dialSet.candidates), saveStore.saveCount(), err)
	}
}

func TestPeerResolverPreservesCancellationAndDoesNotFallback(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(ctx context.Context, _ peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		<-ctx.Done()
		return ResolvedPeerRecord{}, ctx.Err()
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory, dht)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := resolver.resolve(ctx, target); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error = %v", err)
	}
	if dht.callCount() != 0 {
		t.Fatalf("DHT called after cancellation: %d", dht.callCount())
	}
}

func TestPeerResolverCoalescesConcurrentResolutionPerPeer(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	started := make(chan struct{})
	release := make(chan struct{})
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		if directory.callCount() == 1 {
			close(started)
		}
		<-release
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.30/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory)

	type outcome struct {
		result peerResolution
		err    error
	}
	first := make(chan outcome, 1)
	second := make(chan outcome, 1)
	go func() {
		result, err := resolver.resolve(context.Background(), target)
		first <- outcome{result: result, err: err}
	}()
	<-started
	go func() {
		result, err := resolver.resolve(context.Background(), target)
		second <- outcome{result: result, err: err}
	}()
	close(release)

	for _, result := range []outcome{<-first, <-second} {
		if result.err != nil || len(result.result.dialSet.candidates) != 1 {
			t.Fatalf("concurrent resolve = %+v, %v", result.result, result.err)
		}
	}
	if directory.callCount() != 1 {
		t.Fatalf("directory calls = %d, want coalesced 1", directory.callCount())
	}
}

func TestPeerResolverWaiterCanCancelWhilePeerResolutionIsActive(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	started := make(chan struct{})
	release := make(chan struct{})
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		close(started)
		<-release
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.40/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory)
	firstDone := make(chan error, 1)
	go func() {
		_, err := resolver.resolve(context.Background(), target)
		firstDone <- err
	}()
	<-started

	waiterCtx, cancelWaiter := context.WithCancel(context.Background())
	cancelWaiter()
	if _, err := resolver.resolve(waiterCtx, target); !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting resolve error = %v", err)
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("active resolve error = %v", err)
	}
}

func TestPeerResolverDoesNotInheritAbandonedCallCancellation(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	started := make(chan struct{})
	releaseCanceledCall := make(chan struct{})
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(ctx context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		if directory.callCount() == 1 {
			close(started)
			<-ctx.Done()
			<-releaseCanceledCall
			return ResolvedPeerRecord{}, ctx.Err()
		}
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.41/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory)

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() {
		_, err := resolver.resolve(firstCtx, target)
		firstDone <- err
	}()
	<-started
	cancelFirst()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first resolve error = %v", err)
	}

	secondDone := make(chan error, 1)
	go func() {
		_, err := resolver.resolve(context.Background(), target)
		secondDone <- err
	}()
	waitForResolverWaiters(t, resolver, target, 1)
	close(releaseCanceledCall)
	if err := <-secondDone; err != nil {
		t.Fatalf("second resolve inherited abandoned cancellation: %v", err)
	}
	if directory.callCount() != 2 {
		t.Fatalf("directory calls = %d, want canceled call plus retry", directory.callCount())
	}
}

func TestPeerResolverDoesNotReactivateSameDirectoryVersionFromTombstone(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	record := mustDirectoryRecord(t, target, "/ip4/192.0.2.50/tcp/4001", 5, 7, now, now.Add(5*time.Minute))
	set := newPeerRecordSet(target)
	if _, err := set.accept(record, now); err != nil {
		t.Fatal(err)
	}
	store := newFakePeerRecordTombstoneRepository()
	store.records[target] = set.tombstone()
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(context.Context, peer.ID, peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return record, nil
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/203.0.113.50/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, store, directory, dht)

	result, err := resolver.resolve(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("same-version replay fallback = %+v", result.dialSet.candidates)
	}
}

func TestPeerResolverUsesFreshDHTObservationAfterTombstoneRestore(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	record := mustDirectoryRecord(t, target, "/ip4/192.0.2.60/tcp/4001", 8, 2, now, now.Add(5*time.Minute))
	set := newPeerRecordSet(target)
	if _, err := set.accept(record, now); err != nil {
		t.Fatal(err)
	}
	store := newFakePeerRecordTombstoneRepository()
	store.records[target] = set.tombstone()
	directory := fakeResolverErrorSource(peerAddressSourceDirectory, errPeerResolverSourceUnavailable)
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(
			t,
			got,
			got,
			"/ip4/203.0.113.60/tcp/4001",
			peerAddressSourceDHT,
			query.observationEpoch,
			query.sourceVersion,
			now,
			now.Add(time.Minute),
		), nil
	}
	resolver := mustPeerResolver(t, now, store, directory, dht)

	result, err := resolver.resolve(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("fresh DHT fallback = %+v", result.dialSet.candidates)
	}
}

func TestPeerResolverRejectsObservationNotBoundToQuery(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		version := query.sourceVersion
		if dht.callCount() == 1 {
			version += 1_000_000
		}
		return mustObservedRecord(t, got, got, "/ip4/203.0.113.70/tcp/4001", peerAddressSourceDHT, query.observationEpoch, version, now, now.Add(time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), dht)

	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverInvalidDiscovery) {
		t.Fatalf("query mismatch error = %v", err)
	}
	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 {
		t.Fatalf("recovery after poisoned version = %+v, %v", result, err)
	}
}

func TestPeerResolverCoalescesConcurrentFailure(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	started := make(chan struct{})
	release := make(chan struct{})
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(context.Context, peer.ID, peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		close(started)
		<-release
		return ResolvedPeerRecord{}, errPeerResolverSourceUnavailable
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory)

	first := make(chan error, 1)
	second := make(chan error, 1)
	go func() { _, err := resolver.resolve(context.Background(), target); first <- err }()
	<-started
	go func() { _, err := resolver.resolve(context.Background(), target); second <- err }()
	waitForResolverWaiters(t, resolver, target, 2)
	close(release)
	for _, err := range []error{<-first, <-second} {
		if !errors.Is(err, errPeerResolverDiscoveryUnavailable) {
			t.Fatalf("coalesced failure = %v", err)
		}
	}
	if directory.callCount() != 1 {
		t.Fatalf("directory calls for shared failure = %d", directory.callCount())
	}
}

func TestPeerResolverChecksExpiryAfterSourceReturns(t *testing.T) {
	target := newTestPeerID(t)
	start := time.Unix(1_720_000_000, 0)
	current := start
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		record := mustObservedRecord(t, got, got, "/ip4/203.0.113.80/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, start, start.Add(time.Minute))
		current = start.Add(time.Minute + time.Second)
		return record, nil
	}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones: newFakePeerRecordTombstoneRepository(),
		sources:    []peerResolverSource{dht},
		now:        func() time.Time { return current },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverInvalidDiscovery) {
		t.Fatalf("expired-on-return error = %v", err)
	}
}

func TestPeerResolverTreatsSourceLocalTimeoutAsUnavailable(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := fakeResolverErrorSource(peerAddressSourceDirectory, context.DeadlineExceeded)
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/203.0.113.90/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, newFakePeerRecordTombstoneRepository(), directory, dht)
	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 {
		t.Fatalf("local timeout fallback = %+v, %v", result, err)
	}
}

func TestPeerResolverEnforcesSourceTimeoutAndContinuesFallback(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(ctx context.Context, _ peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		<-ctx.Done()
		return ResolvedPeerRecord{}, ctx.Err()
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/203.0.113.91/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones:    newFakePeerRecordTombstoneRepository(),
		sources:       []peerResolverSource{directory, dht},
		now:           func() time.Time { return now },
		sourceTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 {
		t.Fatalf("enforced timeout fallback = %+v, %v", result, err)
	}
	if directory.callCount() != 1 || dht.callCount() != 1 {
		t.Fatalf("source calls directory=%d dht=%d", directory.callCount(), dht.callCount())
	}
}

func TestPeerResolverRejectsRecordReturnedAfterSourceTimeout(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(ctx context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		<-ctx.Done()
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.92/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	dht.resolveFunc = func(_ context.Context, got peer.ID, query peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustObservedRecord(t, got, got, "/ip4/203.0.113.92/tcp/4001", peerAddressSourceDHT, query.observationEpoch, query.sourceVersion, now, now.Add(time.Minute)), nil
	}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones:    newFakePeerRecordTombstoneRepository(),
		sources:       []peerResolverSource{directory, dht},
		now:           func() time.Time { return now },
		sourceTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 || result.dialSet.candidates[0].source != peerAddressSourceDHT {
		t.Fatalf("late record fallback = %+v, %v", result, err)
	}
	if store := resolver.tombstones.(*fakePeerRecordTombstoneRepository); store.saveCount() != 0 {
		t.Fatalf("late directory record persisted %d times", store.saveCount())
	}
}

func TestPeerResolverRejectsFallbackWhileAuthorityTombstoneIsConflicted(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	first := mustDirectoryRecord(t, target, "/ip4/192.0.2.93/tcp/4001", 4, 2, now, now.Add(5*time.Minute))
	conflict := mustDirectoryRecord(t, target, "/ip4/192.0.2.94/tcp/4001", 4, 2, now, now.Add(5*time.Minute))
	set := newPeerRecordSet(target)
	if _, err := set.accept(first, now); err != nil {
		t.Fatal(err)
	}
	if _, err := set.accept(conflict, now); !errors.Is(err, errResolvedPeerRecordConflict) {
		t.Fatalf("build conflict floor: %v", err)
	}
	store := newFakePeerRecordTombstoneRepository()
	store.records[target] = set.tombstone()
	directory := fakeResolverErrorSource(peerAddressSourceDirectory, errPeerResolverSourceUnavailable)
	dht := &fakePeerResolverSource{source: peerAddressSourceDHT}
	resolver := mustPeerResolver(t, now, store, directory, dht)

	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverAuthorityRejected) {
		t.Fatalf("conflicted authority error = %v", err)
	}
	if dht.callCount() != 0 {
		t.Fatalf("DHT called behind conflicted authority: %d", dht.callCount())
	}
}

func TestPeerResolverHigherDirectoryVersionUnfreezesAuthorityConflict(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	first := mustDirectoryRecord(t, target, "/ip4/192.0.2.95/tcp/4001", 4, 2, now, now.Add(5*time.Minute))
	conflict := mustDirectoryRecord(t, target, "/ip4/192.0.2.96/tcp/4001", 4, 2, now, now.Add(5*time.Minute))
	set := newPeerRecordSet(target)
	if _, err := set.accept(first, now); err != nil {
		t.Fatal(err)
	}
	if _, err := set.accept(conflict, now); !errors.Is(err, errResolvedPeerRecordConflict) {
		t.Fatal(err)
	}
	store := newFakePeerRecordTombstoneRepository()
	store.records[target] = set.tombstone()
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.97/tcp/4001", 4, 3, now, now.Add(5*time.Minute)), nil
	}
	resolver := mustPeerResolver(t, now, store, directory)

	result, err := resolver.resolve(context.Background(), target)
	if err != nil || len(result.dialSet.candidates) != 1 {
		t.Fatalf("higher authority recovery = %+v, %v", result, err)
	}
}

func TestPeerResolverDoesNotRetryWrappedPersistenceCancellation(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	store := newFakePeerRecordTombstoneRepository()
	store.loadErr = context.Canceled
	resolver := mustPeerResolver(t, now, store, fakeResolverErrorSource(peerAddressSourceDirectory, errPeerResolverSourceNotFound))

	if _, err := resolver.resolve(context.Background(), target); !errors.Is(err, errPeerResolverPersistenceUnavailable) {
		t.Fatalf("wrapped persistence cancellation = %v", err)
	}
}

func TestPeerResolverBoundsAndEvictsIdlePeerState(t *testing.T) {
	now := time.Unix(1_720_000_000, 0)
	current := now
	source := fakeResolverErrorSource(peerAddressSourceDirectory, errPeerResolverSourceNotFound)
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones:       newFakePeerRecordTombstoneRepository(),
		sources:          []peerResolverSource{source},
		now:              func() time.Time { return current },
		maxPeerStates:    2,
		peerStateIdleTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := resolver.resolve(context.Background(), newTestPeerID(t)); !errors.Is(err, errPeerResolverPeerNotFound) {
			t.Fatal(err)
		}
	}
	if _, err := resolver.resolve(context.Background(), newTestPeerID(t)); !errors.Is(err, errPeerResolverCapacity) {
		t.Fatalf("capacity error = %v", err)
	}
	current = now.Add(2 * time.Minute)
	if _, err := resolver.resolve(context.Background(), newTestPeerID(t)); !errors.Is(err, errPeerResolverPeerNotFound) {
		t.Fatalf("resolve after idle eviction = %v", err)
	}
	if len(resolver.peers) > 2 {
		t.Fatalf("peer state count = %d, want <= 2", len(resolver.peers))
	}
}

func TestPeerResolverNeverEvictsActiveStateAfterIdleTTL(t *testing.T) {
	now := time.Unix(1_720_000_000, 0)
	current := now
	activeTarget := newTestPeerID(t)
	otherTarget := newTestPeerID(t)
	started := make(chan struct{})
	release := make(chan struct{})
	directory := &fakePeerResolverSource{source: peerAddressSourceDirectory}
	directory.resolveFunc = func(_ context.Context, got peer.ID, _ peerResolverSourceQuery) (ResolvedPeerRecord, error) {
		close(started)
		<-release
		return mustDirectoryRecord(t, got, "/ip4/192.0.2.98/tcp/4001", 1, 1, now, now.Add(5*time.Minute)), nil
	}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones:       newFakePeerRecordTombstoneRepository(),
		sources:          []peerResolverSource{directory},
		now:              func() time.Time { return current },
		maxPeerStates:    1,
		peerStateIdleTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	activeDone := make(chan error, 1)
	go func() {
		_, err := resolver.resolve(context.Background(), activeTarget)
		activeDone <- err
	}()
	<-started
	current = now.Add(2 * time.Minute)
	if _, err := resolver.resolve(context.Background(), otherTarget); !errors.Is(err, errPeerResolverCapacity) {
		t.Fatalf("active state capacity error = %v", err)
	}
	close(release)
	if err := <-activeDone; err != nil {
		t.Fatalf("active resolve = %v", err)
	}
}

func waitForResolverWaiters(t *testing.T, resolver *peerResolver, target peer.ID, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resolver.mu.Lock()
		state := resolver.peers[target]
		resolver.mu.Unlock()
		if state != nil {
			state.mu.Lock()
			waiters := 0
			if state.inflight != nil {
				waiters = state.inflight.waiters
			}
			state.mu.Unlock()
			if waiters == want {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("resolver waiters did not reach %d", want)
}

type fakePeerResolverSource struct {
	mu            sync.Mutex
	source        peerAddressSource
	calls         int
	identifyScope *identifyCommitScope
	resultFunc    func(context.Context, peer.ID, peerResolverSourceQuery) (peerResolverSourceResult, error)
	resolveFunc   func(context.Context, peer.ID, peerResolverSourceQuery) (ResolvedPeerRecord, error)
}

func (s *fakePeerResolverSource) addressSource() peerAddressSource {
	return s.source
}

func (s *fakePeerResolverSource) resolve(ctx context.Context, target peer.ID, query peerResolverSourceQuery) (peerResolverSourceResult, error) {
	s.mu.Lock()
	s.calls++
	resolveFunc := s.resolveFunc
	resultFunc := s.resultFunc
	s.mu.Unlock()
	if resultFunc != nil {
		return resultFunc(ctx, target, query)
	}
	if resolveFunc == nil {
		return peerResolverSourceResult{}, errPeerResolverSourceNotFound
	}
	record, err := resolveFunc(ctx, target, query)
	return peerResolverSourceResult{record: record, identifyScope: s.identifyScope}, err
}

func newIdentifyScopeFactoryForTest(t *testing.T, target peer.ID) func() *identifyCommitScope {
	t.Helper()
	rounds := &identifyNetworkRoundState{}
	round, err := rounds.start("host-identify-cache-test")
	if err != nil {
		t.Fatal(err)
	}
	connections := &identifyConnectionState{}
	connection := peerIdentityConnection{target: target, connectionID: "conn-identify-cache-test"}
	if err := connections.replace(connection); err != nil {
		t.Fatal(err)
	}
	return func() *identifyCommitScope {
		scope, err := newIdentifyCommitScope(rounds, round, connections, connection)
		if err != nil {
			t.Fatal(err)
		}
		return &scope
	}
}

func mustIdentifyCommitScopeForTest(t *testing.T, target peer.ID) *identifyCommitScope {
	t.Helper()
	rounds := &identifyNetworkRoundState{}
	round, err := rounds.start("host-test")
	if err != nil {
		t.Fatal(err)
	}
	connections := &identifyConnectionState{}
	connection := peerIdentityConnection{target: target, connectionID: "conn-test"}
	if err := connections.replace(connection); err != nil {
		t.Fatal(err)
	}
	scope, err := newIdentifyCommitScope(rounds, round, connections, connection)
	if err != nil {
		t.Fatal(err)
	}
	return &scope
}

func (s *fakePeerResolverSource) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func fakeResolverErrorSource(source peerAddressSource, err error) *fakePeerResolverSource {
	return &fakePeerResolverSource{
		source: source,
		resolveFunc: func(context.Context, peer.ID, peerResolverSourceQuery) (ResolvedPeerRecord, error) {
			return ResolvedPeerRecord{}, err
		},
	}
}

type fakePeerRecordTombstoneRepository struct {
	mu        sync.Mutex
	records   map[peer.ID]peerRecordTombstone
	loadErr   error
	saveErr   error
	saveCalls int
}

func newFakePeerRecordTombstoneRepository() *fakePeerRecordTombstoneRepository {
	return &fakePeerRecordTombstoneRepository{records: make(map[peer.ID]peerRecordTombstone)}
}

func (s *fakePeerRecordTombstoneRepository) load(target peer.ID) (peerRecordTombstone, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loadErr != nil {
		return peerRecordTombstone{}, false, s.loadErr
	}
	record, found := s.records[target]
	return record, found, nil
}

func (s *fakePeerRecordTombstoneRepository) save(record peerRecordTombstone) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveCalls++
	if s.saveErr != nil {
		return s.saveErr
	}
	target, err := peerIDFromTombstone(record)
	if err != nil {
		return err
	}
	s.records[target] = record
	return nil
}

func (s *fakePeerRecordTombstoneRepository) saveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveCalls
}

func mustPeerResolver(
	t *testing.T,
	now time.Time,
	store peerRecordTombstoneRepository,
	sources ...peerResolverSource,
) *peerResolver {
	t.Helper()
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones: store,
		sources:    sources,
		now:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	return resolver
}
