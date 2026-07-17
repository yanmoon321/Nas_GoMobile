package nasapp

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestDirectoryResolvedPeerRecordNormalizesAndValidatesTargetAddresses(t *testing.T) {
	target := newTestPeerID(t)
	relay := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	record, err := newDirectoryResolvedPeerRecord(
		target,
		[]ma.Multiaddr{
			ma.StringCast(fmt.Sprintf("/ip4/192.0.2.10/tcp/4001/p2p/%s", target)),
			ma.StringCast(fmt.Sprintf("/ip4/198.51.100.10/tcp/31003/p2p/%s/p2p-circuit/p2p/%s", relay, target)),
		},
		2,
		1,
		now,
		now.Add(5*time.Minute),
		directoryRecordIntegrityVerified,
	)
	if err != nil {
		t.Fatal(err)
	}

	want := []string{
		"/ip4/192.0.2.10/tcp/4001",
		fmt.Sprintf("/ip4/198.51.100.10/tcp/31003/p2p/%s/p2p-circuit", relay),
	}
	for i, addr := range record.addrs {
		if got := addr.String(); got != want[i] {
			t.Fatalf("normalized address %d = %s, want %s", i, got, want[i])
		}
	}

	other := newTestPeerID(t)
	_, err = newDirectoryResolvedPeerRecord(
		target,
		[]ma.Multiaddr{ma.StringCast(fmt.Sprintf("/ip4/192.0.2.11/tcp/4001/p2p/%s", other))},
		2,
		2,
		now,
		now.Add(5*time.Minute),
		directoryRecordIntegrityVerified,
	)
	if !errors.Is(err, errResolvedPeerRecordPeerMismatch) {
		t.Fatalf("wrong target error = %v, want peer mismatch", err)
	}
}

func TestDirectoryResolvedPeerRecordRequiresAuthorityMetadata(t *testing.T) {
	target := newTestPeerID(t)
	addr := ma.StringCast("/ip4/192.0.2.10/tcp/4001")
	now := time.Unix(1_720_000_000, 0)
	tests := []struct {
		name      string
		epoch     uint64
		version   uint64
		expiresAt time.Time
		integrity directoryRecordIntegrity
		wantError error
	}{
		{name: "missing epoch", version: 1, expiresAt: now.Add(time.Minute), integrity: directoryRecordIntegrityVerified, wantError: errResolvedPeerRecordInvalid},
		{name: "missing version", epoch: 1, expiresAt: now.Add(time.Minute), integrity: directoryRecordIntegrityVerified, wantError: errResolvedPeerRecordInvalid},
		{name: "not integrity verified", epoch: 1, version: 1, expiresAt: now.Add(time.Minute), wantError: errResolvedPeerRecordIntegrity},
		{name: "not expiring", epoch: 1, version: 1, expiresAt: now, integrity: directoryRecordIntegrityVerified, wantError: errResolvedPeerRecordInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newDirectoryResolvedPeerRecord(target, []ma.Multiaddr{addr}, tt.epoch, tt.version, now, tt.expiresAt, tt.integrity)
			if !errors.Is(err, tt.wantError) {
				t.Fatalf("error = %v, want %v", err, tt.wantError)
			}
		})
	}
}

func TestPeerRecordSetUsesLocalEpochBarrierForObservedCandidates(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	set := newPeerRecordSet(target)
	initialEpoch := set.observationEpoch()
	oldDHT := mustObservedRecord(t, target, target, "/ip4/203.0.113.10/tcp/4001", peerAddressSourceDHT, initialEpoch, 1, now, now.Add(time.Minute))
	if decision, err := set.accept(oldDHT, now); err != nil || decision != peerRecordAccepted {
		t.Fatalf("accept old DHT = %v, %v", decision, err)
	}

	directory := mustDirectoryRecord(t, target, "/ip4/192.0.2.30/tcp/4001", 4, 1, now.Add(-time.Minute), now.Add(4*time.Minute))
	if decision, err := set.accept(directory, now); err != nil || decision != peerRecordAccepted {
		t.Fatalf("accept directory = %v, %v", decision, err)
	}
	if set.observationEpoch() == initialEpoch {
		t.Fatal("directory epoch replacement did not advance local observation epoch")
	}

	lateOldDHT := mustObservedRecord(t, target, target, "/ip4/203.0.113.11/tcp/4001", peerAddressSourceDHT, initialEpoch, 2, now.Add(time.Second), now.Add(time.Minute))
	if decision, err := set.accept(lateOldDHT, now.Add(time.Second)); err != nil || decision != peerRecordStale {
		t.Fatalf("late old DHT = %v, %v; want stale", decision, err)
	}

	currentIdentify := mustObservedRecord(t, target, target, "/ip4/192.0.2.31/tcp/4001", peerAddressSourceIdentify, set.observationEpoch(), 1, now.Add(time.Second), now.Add(2*time.Minute))
	if decision, err := set.accept(currentIdentify, now.Add(time.Second)); err != nil || decision != peerRecordAccepted {
		t.Fatalf("current Identify = %v, %v", decision, err)
	}

	dialSet := set.acceptedDialSet(now.Add(time.Second))
	wantSources := []peerAddressSource{peerAddressSourceDirectory, peerAddressSourceIdentify}
	if len(dialSet.candidates) != len(wantSources) {
		t.Fatalf("dial candidates = %+v", dialSet.candidates)
	}
	for i, source := range wantSources {
		if dialSet.candidates[i].source != source {
			t.Fatalf("candidate %d source = %s, want %s", i, dialSet.candidates[i].source, source)
		}
	}
}

func TestPeerRecordSetFreezesConflictingAuthorityUntilHigherVersion(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	set := newPeerRecordSet(target)
	v1 := mustDirectoryRecord(t, target, "/ip4/192.0.2.20/tcp/4001", 3, 1, now, now.Add(5*time.Minute))
	if decision, err := set.accept(v1, now); err != nil || decision != peerRecordAccepted {
		t.Fatalf("accept v1 = %v, %v", decision, err)
	}
	if decision, err := set.accept(v1, now); err != nil || decision != peerRecordDuplicate {
		t.Fatalf("duplicate v1 = %v, %v", decision, err)
	}

	conflict := mustDirectoryRecord(t, target, "/ip4/192.0.2.21/tcp/4001", 3, 1, now, now.Add(5*time.Minute))
	if _, err := set.accept(conflict, now); !errors.Is(err, errResolvedPeerRecordConflict) {
		t.Fatalf("same version conflict error = %v", err)
	}
	if got := set.acceptedDialSet(now); len(got.candidates) != 0 {
		t.Fatalf("conflicted authority remains dialable: %+v", got.candidates)
	}

	// Version, not remote wall-clock ordering, is authoritative within one epoch.
	v2 := mustDirectoryRecord(t, target, "/ip4/192.0.2.22/tcp/4001", 3, 2, now.Add(-time.Second), now.Add(4*time.Minute))
	if decision, err := set.accept(v2, now); err != nil || decision != peerRecordReplaced {
		t.Fatalf("accept v2 = %v, %v", decision, err)
	}
	if got := set.acceptedDialSet(now).addrInfo(); len(got.Addrs) != 1 || got.Addrs[0].String() != "/ip4/192.0.2.22/tcp/4001" {
		t.Fatalf("v2 dial set = %v", got.Addrs)
	}
}

func TestPeerRecordSetPreservesSourceAndExpiryInDialOrder(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	set := newPeerRecordSet(target)
	directory := mustDirectoryRecord(t, target, "/ip4/192.0.2.30/tcp/4001", 1, 1, now, now.Add(4*time.Minute))
	if _, err := set.accept(directory, now); err != nil {
		t.Fatal(err)
	}
	epoch := set.observationEpoch()
	records := []ResolvedPeerRecord{
		mustObservedRecord(t, target, target, "/ip4/192.0.2.31/tcp/4001", peerAddressSourceIdentify, epoch, 1, now, now.Add(2*time.Minute)),
		mustObservedRecord(t, target, target, "/ip4/203.0.113.11/tcp/4001", peerAddressSourceDHT, epoch, 1, now, now.Add(time.Minute)),
		mustObservedRecord(t, target, target, "/ip4/198.51.100.11/tcp/4001", peerAddressSourceLegacy, epoch, 1, now, now.Add(30*time.Second)),
	}
	for _, record := range records {
		if _, err := set.accept(record, now); err != nil {
			t.Fatal(err)
		}
	}

	wantSources := []peerAddressSource{
		peerAddressSourceDirectory,
		peerAddressSourceIdentify,
		peerAddressSourceDHT,
		peerAddressSourceLegacy,
	}
	dialSet := set.acceptedDialSet(now)
	if len(dialSet.candidates) != len(wantSources) {
		t.Fatalf("dial candidates = %+v", dialSet.candidates)
	}
	for i, source := range wantSources {
		candidate := dialSet.candidates[i]
		if candidate.source != source || candidate.expiresAt.IsZero() {
			t.Fatalf("candidate %d = %+v, want source %s with expiry", i, candidate, source)
		}
	}
}

func TestPeerRecordSetInvalidatesOnlyIdentifyCandidate(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	set := newPeerRecordSet(target)
	directory := mustDirectoryRecord(t, target, "/ip4/192.0.2.40/tcp/4001", 1, 1, now, now.Add(4*time.Minute))
	if _, err := set.accept(directory, now); err != nil {
		t.Fatal(err)
	}
	epoch := set.observationEpoch()
	for _, record := range []ResolvedPeerRecord{
		mustObservedRecord(t, target, target, "/ip4/198.51.100.40/tcp/4001", peerAddressSourceIdentify, epoch, 1, now, now.Add(2*time.Minute)),
		mustObservedRecord(t, target, target, "/ip4/203.0.113.40/tcp/4001", peerAddressSourceDHT, epoch, 1, now, now.Add(time.Minute)),
	} {
		if _, err := set.accept(record, now); err != nil {
			t.Fatal(err)
		}
	}
	if !set.invalidateIdentifyCandidate() {
		t.Fatal("existing Identify candidate was not invalidated")
	}
	if set.invalidateIdentifyCandidate() {
		t.Fatal("second invalidation reported a removed candidate")
	}
	if got := set.observationEpoch(); got != epoch {
		t.Fatalf("Identify invalidation advanced observation round: %d -> %d", epoch, got)
	}
	dialSet := set.acceptedDialSet(now)
	want := []peerAddressSource{peerAddressSourceDirectory, peerAddressSourceDHT}
	if len(dialSet.candidates) != len(want) {
		t.Fatalf("dial candidates after Identify invalidation = %+v", dialSet.candidates)
	}
	for i, source := range want {
		if dialSet.candidates[i].source != source {
			t.Fatalf("candidate %d source = %s, want %s", i, dialSet.candidates[i].source, source)
		}
	}
}

func TestPeerRecordSetDoesNotReviveExpiredRecordAfterClockRollback(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	set := newPeerRecordSet(target)
	record := mustObservedRecord(t, target, target, "/ip4/203.0.113.20/tcp/4001", peerAddressSourceDHT, set.observationEpoch(), 1, now, now.Add(30*time.Second))
	if _, err := set.accept(record, now); err != nil {
		t.Fatal(err)
	}
	if got := set.acceptedDialSet(now.Add(31 * time.Second)); len(got.candidates) != 0 {
		t.Fatalf("expired candidates = %+v", got.candidates)
	}
	if got := set.acceptedDialSet(now); len(got.candidates) != 0 {
		t.Fatalf("clock rollback revived candidates = %+v", got.candidates)
	}
}

func TestPeerRecordTombstoneRestoresEpochFloor(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	set := newPeerRecordSet(target)
	current := mustDirectoryRecord(t, target, "/ip4/192.0.2.20/tcp/4001", 2, 1, now, now.Add(time.Minute))
	if _, err := set.accept(current, now); err != nil {
		t.Fatal(err)
	}
	if got := set.acceptedDialSet(now.Add(2 * time.Minute)); len(got.candidates) != 0 {
		t.Fatalf("expired directory candidates = %+v", got.candidates)
	}
	encoded, err := marshalPeerRecordTombstone(set.tombstone())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := unmarshalPeerRecordTombstone(encoded)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := newPeerRecordSetFromTombstone(target, decoded)
	if err != nil {
		t.Fatal(err)
	}
	old := mustDirectoryRecord(t, target, "/ip4/192.0.2.19/tcp/4001", 1, 99, now, now.Add(5*time.Minute))
	if decision, err := restored.accept(old, now); err != nil || decision != peerRecordStale {
		t.Fatalf("old epoch after restore = %v, %v; want stale", decision, err)
	}
	if decision, err := restored.accept(current, now); err != nil || decision != peerRecordDuplicate {
		t.Fatalf("same version replay after restore = %v, %v; want duplicate without activation", decision, err)
	}
	if got := restored.acceptedDialSet(now); len(got.candidates) != 0 {
		t.Fatalf("same version replay revived candidates = %+v", got.candidates)
	}
	higher := mustDirectoryRecord(t, target, "/ip4/192.0.2.21/tcp/4001", 2, 2, now, now.Add(5*time.Minute))
	if decision, err := restored.accept(higher, now); err != nil || decision != peerRecordReplaced {
		t.Fatalf("higher version after restore = %v, %v", decision, err)
	}
}

func TestPeerRecordSetRejectsWrongDeclaredPeerFutureAndExcessTTL(t *testing.T) {
	target := newTestPeerID(t)
	other := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	set := newPeerRecordSet(target)

	_, err := newObservedResolvedPeerRecord(
		target,
		other,
		[]ma.Multiaddr{ma.StringCast("/ip4/203.0.113.20/tcp/4001")},
		peerAddressSourceDHT,
		set.observationEpoch(),
		1,
		now,
		now.Add(time.Minute),
	)
	if !errors.Is(err, errResolvedPeerRecordPeerMismatch) {
		t.Fatalf("declared peer error = %v", err)
	}

	future := mustObservedRecord(t, target, target, "/ip4/203.0.113.21/tcp/4001", peerAddressSourceDHT, set.observationEpoch(), 1, now.Add(time.Minute), now.Add(90*time.Second))
	if _, err := set.accept(future, now); !errors.Is(err, errResolvedPeerRecordInvalid) {
		t.Fatalf("future observation error = %v", err)
	}

	longLivedDHT := mustObservedRecord(t, target, target, "/ip4/203.0.113.22/tcp/4001", peerAddressSourceDHT, set.observationEpoch(), 1, now, now.Add(2*time.Minute))
	if _, err := set.accept(longLivedDHT, now); !errors.Is(err, errResolvedPeerRecordInvalid) {
		t.Fatalf("long-lived DHT error = %v", err)
	}
}

func TestResolvedPeerRecordRejectsOversizedAndUnsupportedAddressInput(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	tooMany := make([]ma.Multiaddr, maxResolvedPeerRecordRawAddresses+1)
	for i := range tooMany {
		tooMany[i] = ma.StringCast("/ip4/192.0.2.50/tcp/4001")
	}
	if _, err := newDirectoryResolvedPeerRecord(target, tooMany, 1, 1, now, now.Add(time.Minute), directoryRecordIntegrityVerified); !errors.Is(err, errResolvedPeerRecordInvalid) {
		t.Fatalf("oversized address input error = %v", err)
	}
	if _, err := newDirectoryResolvedPeerRecord(
		target,
		[]ma.Multiaddr{ma.StringCast("/unix/tmp/nasapp.sock")},
		1,
		1,
		now,
		now.Add(time.Minute),
		directoryRecordIntegrityVerified,
	); !errors.Is(err, errResolvedPeerRecordInvalid) {
		t.Fatalf("unsupported transport error = %v", err)
	}
	malformed := []struct {
		addr      string
		wantError error
	}{
		{addr: fmt.Sprintf("/ip4/192.0.2.50/tcp/4001/p2p/%s", newTestPeerID(t)), wantError: errResolvedPeerRecordPeerMismatch},
		{addr: fmt.Sprintf("/ip4/192.0.2.50/tcp/4001/p2p-circuit/p2p/%s", target), wantError: errResolvedPeerRecordInvalid},
	}
	for _, tt := range malformed {
		if _, err := newDirectoryResolvedPeerRecord(
			target,
			[]ma.Multiaddr{ma.StringCast(tt.addr)},
			1,
			1,
			now,
			now.Add(time.Minute),
			directoryRecordIntegrityVerified,
		); !errors.Is(err, tt.wantError) {
			t.Fatalf("malformed circuit %s error = %v, want %v", tt.addr, err, tt.wantError)
		}
	}
}

func TestPeerRecordSetCopiesPolicyTTLMap(t *testing.T) {
	target := newTestPeerID(t)
	now := time.Unix(1_720_000_000, 0)
	policy := defaultPeerRecordPolicy()
	set := newPeerRecordSetWithPolicy(target, policy)
	policy.maxObservationTTL[peerAddressSourceDHT] = 10 * time.Minute
	record := mustObservedRecord(t, target, target, "/ip4/203.0.113.30/tcp/4001", peerAddressSourceDHT, set.observationEpoch(), 1, now, now.Add(2*time.Minute))
	if _, err := set.accept(record, now); !errors.Is(err, errResolvedPeerRecordInvalid) {
		t.Fatalf("mutated caller policy changed set TTL: %v", err)
	}
}

func mustDirectoryRecord(t *testing.T, target peer.ID, addr string, epoch, version uint64, issuedAt, expiresAt time.Time) ResolvedPeerRecord {
	t.Helper()
	record, err := newDirectoryResolvedPeerRecord(
		target,
		[]ma.Multiaddr{ma.StringCast(addr)},
		epoch,
		version,
		issuedAt,
		expiresAt,
		directoryRecordIntegrityVerified,
	)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func mustObservedRecord(
	t *testing.T,
	expectedPeer peer.ID,
	declaredPeer peer.ID,
	addr string,
	source peerAddressSource,
	resolverEpoch uint64,
	sourceVersion uint64,
	observedAt time.Time,
	expiresAt time.Time,
) ResolvedPeerRecord {
	t.Helper()
	record, err := newObservedResolvedPeerRecord(
		expectedPeer,
		declaredPeer,
		[]ma.Multiaddr{ma.StringCast(addr)},
		source,
		resolverEpoch,
		sourceVersion,
		observedAt,
		expiresAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	return record
}
