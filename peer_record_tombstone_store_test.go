package nasapp

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestFilePeerRecordTombstoneStoreRoundTripsMultiplePeers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resolver", "peer_record_tombstones.json")
	store, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	firstPeer := newTestPeerID(t)
	secondPeer := newTestPeerID(t)
	first := testPeerRecordTombstone(firstPeer, 2, 3, "11", false)
	second := testPeerRecordTombstone(secondPeer, 4, 1, "22", true)

	for _, tombstone := range []peerRecordTombstone{first, second} {
		if err := store.save(tombstone); err != nil {
			t.Fatal(err)
		}
	}

	reloaded, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []peerRecordTombstone{first, second} {
		peerID, err := peerIDFromTombstone(want)
		if err != nil {
			t.Fatal(err)
		}
		got, found, err := reloaded.load(peerID)
		if err != nil {
			t.Fatal(err)
		}
		if !found || got != want {
			t.Fatalf("load %s = %+v, %t; want %+v", peerID, got, found, want)
		}
	}

	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Fatalf("tombstone file mode = %o, want 600", got)
		}
	}
}

func TestFilePeerRecordTombstoneStoreRejectsRollbackAndConflictClearing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "peer_record_tombstones.json")
	store, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	target := newTestPeerID(t)
	current := testPeerRecordTombstone(target, 3, 2, "33", true)
	if err := store.save(current); err != nil {
		t.Fatal(err)
	}

	rollback := testPeerRecordTombstone(target, 2, 99, "44", false)
	if err := store.save(rollback); !errors.Is(err, errPeerRecordTombstoneRollback) {
		t.Fatalf("rollback error = %v", err)
	}
	clearConflict := current
	clearConflict.Conflicted = false
	if err := store.save(clearConflict); !errors.Is(err, errPeerRecordTombstoneConflict) {
		t.Fatalf("clear conflict error = %v", err)
	}
	if err := store.save(current); err != nil {
		t.Fatalf("idempotent save: %v", err)
	}

	higher := testPeerRecordTombstone(target, 3, 3, "55", false)
	if err := store.save(higher); err != nil {
		t.Fatal(err)
	}
	got, found, err := store.load(target)
	if err != nil || !found || got != higher {
		t.Fatalf("higher tombstone = %+v, %t, %v", got, found, err)
	}
}

func TestFilePeerRecordTombstoneStoreDoesNotOverwriteCorruptState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "peer_record_tombstones.json")
	corrupt := []byte(`{"schema":1,"records":[`)
	if err := os.WriteFile(path, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	target := newTestPeerID(t)
	if _, _, err := store.load(target); !errors.Is(err, errPeerRecordTombstoneStoreCorrupt) {
		t.Fatalf("load corrupt error = %v", err)
	}
	if err := store.save(testPeerRecordTombstone(target, 1, 1, "66", false)); !errors.Is(err, errPeerRecordTombstoneStoreCorrupt) {
		t.Fatalf("save over corrupt error = %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(corrupt) {
		t.Fatalf("corrupt state was overwritten: %q", got)
	}
}

func TestFilePeerRecordTombstoneStoreRejectsUnknownEnvelopeSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "peer_record_tombstones.json")
	if err := os.WriteFile(path, []byte(`{"schema":99,"records":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.load(newTestPeerID(t)); !errors.Is(err, errPeerRecordTombstoneStoreSchema) {
		t.Fatalf("schema error = %v", err)
	}
}

func TestFilePeerRecordTombstoneStoreSharesLockForCanonicalPath(t *testing.T) {
	dir := t.TempDir()
	requestedPath := filepath.Join(dir, "State.json")
	first, err := newFilePeerRecordTombstoneStore(requestedPath)
	if err != nil {
		t.Fatal(err)
	}
	wantPath, err := filepath.Abs(requestedPath)
	if err != nil {
		t.Fatal(err)
	}
	if first.path != filepath.Clean(wantPath) {
		t.Fatalf("store path = %q, want caller-preserving %q", first.path, filepath.Clean(wantPath))
	}
	second, err := newFilePeerRecordTombstoneStore(filepath.Join(dir, ".", "State.json"))
	if err != nil {
		t.Fatal(err)
	}
	if first.pathLock != second.pathLock {
		t.Fatal("stores for one canonical path do not share a lock")
	}

	peers := []interface{ String() string }{newTestPeerID(t), newTestPeerID(t)}
	stores := []*filePeerRecordTombstoneStore{first, second}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range stores {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			if err := stores[index].save(testPeerRecordTombstone(peers[index], 1, 1, "77", false)); err != nil {
				t.Errorf("save %d: %v", index, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	for _, peerValue := range peers {
		tombstone := testPeerRecordTombstone(peerValue, 1, 1, "77", false)
		peerID, err := peerIDFromTombstone(tombstone)
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := first.load(peerID); err != nil || !found {
			t.Fatalf("concurrent peer %s = found %t, err %v", peerID, found, err)
		}
	}
}

func TestFilePeerRecordTombstoneStorePreservesExistingParentMode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows permission bits do not represent directory ACLs")
	}
	dir := filepath.Join(t.TempDir(), "shared")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	store, err := newFilePeerRecordTombstoneStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.save(testPeerRecordTombstone(newTestPeerID(t), 1, 1, "88", false)); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o755 {
		t.Fatalf("parent mode = %o, want unchanged 755", got)
	}
}

func TestFilePeerRecordTombstoneStoreRejectsOversizedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(path, make([]byte, maxPeerRecordTombstoneFileSize+1), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.load(newTestPeerID(t)); !errors.Is(err, errPeerRecordTombstoneStoreCorrupt) {
		t.Fatalf("oversized load error = %v", err)
	}
}

func TestFilePeerRecordTombstoneStoreCommitFailureLeavesCompleteState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	target := newTestPeerID(t)
	old := testPeerRecordTombstone(target, 1, 1, "99", false)
	if err := store.save(old); err != nil {
		t.Fatal(err)
	}

	commitFailure := errors.New("injected commit failure")
	store.commit = func(_, _ string) error { return commitFailure }
	if err := store.save(testPeerRecordTombstone(target, 1, 2, "aa", false)); !errors.Is(err, commitFailure) {
		t.Fatalf("pre-replace failure = %v", err)
	}
	reloaded, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, found, err := reloaded.load(target); err != nil || !found || got != old {
		t.Fatalf("state after pre-replace failure = %+v, %t, %v", got, found, err)
	}

	newValue := testPeerRecordTombstone(target, 1, 2, "aa", false)
	store.commit = func(tempPath, destination string) error {
		if err := replaceTombstoneFile(tempPath, destination); err != nil {
			return err
		}
		return commitFailure
	}
	if err := store.save(newValue); !errors.Is(err, commitFailure) {
		t.Fatalf("post-replace failure = %v", err)
	}
	if got, found, err := reloaded.load(target); err != nil || !found || got != newValue {
		t.Fatalf("state after post-replace failure = %+v, %t, %v", got, found, err)
	}
}

func testPeerRecordTombstone(peerID interface{ String() string }, epoch, version uint64, digestByte string, conflicted bool) peerRecordTombstone {
	return peerRecordTombstone{
		Schema:        peerRecordTombstoneSchema,
		Digest:        peerRecordDigestAlgorithm,
		PeerID:        peerID.String(),
		Epoch:         epoch,
		Version:       version,
		PayloadDigest: strings.Repeat(digestByte, 32),
		Conflicted:    conflicted,
	}
}
