package nasapp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"

	"github.com/libp2p/go-libp2p/core/peer"
)

var (
	errPeerRecordTombstoneRollback     = errors.New("peer record tombstone rollback")
	errPeerRecordTombstoneConflict     = errors.New("peer record tombstone conflict")
	errPeerRecordTombstoneStoreCorrupt = errors.New("peer record tombstone store corrupt")
	errPeerRecordTombstoneStoreSchema  = errors.New("peer record tombstone store schema mismatch")
)

const (
	peerRecordTombstoneFileSchema  = 1
	maxPeerRecordTombstoneFileSize = 1 << 20
)

type peerRecordTombstoneEnvelope struct {
	Schema  int                   `json:"schema"`
	Records []peerRecordTombstone `json:"records"`
}

type filePeerRecordTombstoneStore struct {
	path     string
	pathLock *sync.Mutex
	commit   func(tempPath, destination string) error
}

var peerRecordTombstonePathLocks sync.Map

func newFilePeerRecordTombstoneStore(path string) (*filePeerRecordTombstoneStore, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("%w: empty path", errPeerRecordTombstoneStoreCorrupt)
	}
	canonicalPath, lockKey, err := canonicalTombstonePath(path)
	if err != nil {
		return nil, err
	}
	lockValue, _ := peerRecordTombstonePathLocks.LoadOrStore(lockKey, &sync.Mutex{})
	return &filePeerRecordTombstoneStore{
		path:     canonicalPath,
		pathLock: lockValue.(*sync.Mutex),
		commit:   replaceTombstoneFile,
	}, nil
}

func canonicalTombstonePath(path string) (string, string, error) {
	absolute, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", "", err
	}
	if realParent, err := filepath.EvalSymlinks(filepath.Dir(absolute)); err == nil {
		absolute = filepath.Join(realParent, filepath.Base(absolute))
	}
	absolute = filepath.Clean(absolute)
	lockKey := absolute
	if runtime.GOOS == "windows" {
		lockKey = strings.ToLower(lockKey)
	}
	return absolute, lockKey, nil
}

func (s *filePeerRecordTombstoneStore) load(target peer.ID) (peerRecordTombstone, bool, error) {
	s.pathLock.Lock()
	defer s.pathLock.Unlock()

	records, err := s.loadAllLocked()
	if err != nil {
		return peerRecordTombstone{}, false, err
	}
	record, found := records[target]
	return record, found, nil
}

func (s *filePeerRecordTombstoneStore) save(tombstone peerRecordTombstone) error {
	target, err := peerIDFromTombstone(tombstone)
	if err != nil {
		return err
	}

	s.pathLock.Lock()
	defer s.pathLock.Unlock()

	records, err := s.loadAllLocked()
	if err != nil {
		return err
	}
	if current, exists := records[target]; exists {
		if err := validateTombstoneReplacement(current, tombstone); err != nil {
			return err
		}
		if current == tombstone {
			return nil
		}
	}
	records[target] = tombstone
	return s.writeAllLocked(records)
}

func peerIDFromTombstone(tombstone peerRecordTombstone) (peer.ID, error) {
	target, err := peer.Decode(strings.TrimSpace(tombstone.PeerID))
	if err != nil {
		return "", fmt.Errorf("%w: invalid peer ID", errPeerRecordTombstoneStoreCorrupt)
	}
	if _, err := newPeerRecordSetFromTombstone(target, tombstone); err != nil {
		return "", fmt.Errorf("%w: %v", errPeerRecordTombstoneStoreCorrupt, err)
	}
	return target, nil
}

func validateTombstoneReplacement(current, next peerRecordTombstone) error {
	if next.Epoch < current.Epoch || (next.Epoch == current.Epoch && next.Version < current.Version) {
		return errPeerRecordTombstoneRollback
	}
	if next.Epoch != current.Epoch || next.Version != current.Version {
		return nil
	}
	if next.PayloadDigest != current.PayloadDigest || (current.Conflicted && !next.Conflicted) {
		return errPeerRecordTombstoneConflict
	}
	return nil
}

func (s *filePeerRecordTombstoneStore) loadAllLocked() (map[peer.ID]peerRecordTombstone, error) {
	file, err := os.Open(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return make(map[peer.ID]peerRecordTombstone), nil
		}
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() > maxPeerRecordTombstoneFileSize {
		return nil, fmt.Errorf("%w: file exceeds size limit", errPeerRecordTombstoneStoreCorrupt)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxPeerRecordTombstoneFileSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxPeerRecordTombstoneFileSize {
		return nil, fmt.Errorf("%w: file grew beyond size limit", errPeerRecordTombstoneStoreCorrupt)
	}

	var envelope peerRecordTombstoneEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, fmt.Errorf("%w: %v", errPeerRecordTombstoneStoreCorrupt, err)
	}
	if envelope.Schema != peerRecordTombstoneFileSchema {
		return nil, errPeerRecordTombstoneStoreSchema
	}

	records := make(map[peer.ID]peerRecordTombstone, len(envelope.Records))
	for _, tombstone := range envelope.Records {
		target, err := peerIDFromTombstone(tombstone)
		if err != nil {
			return nil, err
		}
		if _, duplicate := records[target]; duplicate {
			return nil, fmt.Errorf("%w: duplicate peer", errPeerRecordTombstoneStoreCorrupt)
		}
		records[target] = tombstone
	}
	return records, nil
}

func (s *filePeerRecordTombstoneStore) writeAllLocked(records map[peer.ID]peerRecordTombstone) error {
	ordered := make([]peerRecordTombstone, 0, len(records))
	for _, tombstone := range records {
		ordered = append(ordered, tombstone)
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].PeerID < ordered[j].PeerID
	})
	data, err := json.MarshalIndent(peerRecordTombstoneEnvelope{
		Schema:  peerRecordTombstoneFileSchema,
		Records: ordered,
	}, "", "  ")
	if err != nil {
		return err
	}
	if len(data) > maxPeerRecordTombstoneFileSize {
		return fmt.Errorf("%w: encoded file exceeds size limit", errPeerRecordTombstoneStoreCorrupt)
	}

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, ".peer-record-tombstones-*.tmp")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)

	if err := temp.Chmod(0o600); err != nil {
		temp.Close()
		return err
	}
	if _, err := temp.Write(data); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return s.commit(tempPath, s.path)
}
