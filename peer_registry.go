package nasapp

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

const peerRegistryFileName = "peer_registry.json"

type persistedPeerAddr struct {
	PeerID        string `json:"peer_id"`
	Addr          string `json:"addr"`
	Source        string `json:"source"`
	ExpiresAtUnix int64  `json:"expires_at_unix"`
	LastSeenUnix  int64  `json:"last_seen_unix"`
	LastSuccessAt int64  `json:"last_success_at_unix"`
	LastFailureAt int64  `json:"last_failure_at_unix"`
	FailureCount  int    `json:"failure_count"`
}

type peerRegistry struct {
	mu      sync.Mutex
	path    string
	entries map[string]*persistedPeerAddr
}

func newPeerRegistry(path string) *peerRegistry {
	return &peerRegistry{
		path:    path,
		entries: make(map[string]*persistedPeerAddr),
	}
}

func defaultPeerRegistryPath() string {
	if dir, err := os.UserConfigDir(); err == nil && strings.TrimSpace(dir) != "" {
		return filepath.Join(dir, "nasapp", peerRegistryFileName)
	}
	if dir, err := os.UserHomeDir(); err == nil && strings.TrimSpace(dir) != "" {
		return filepath.Join(dir, ".nasapp", peerRegistryFileName)
	}
	return peerRegistryFileName
}

func peerRegistryKey(peerID peer.ID, addr multiaddr.Multiaddr) string {
	return peerID.String() + "|" + addr.String()
}

func (r *peerRegistry) load() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	data, err := os.ReadFile(r.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	var rows []*persistedPeerAddr
	if err := json.Unmarshal(data, &rows); err != nil {
		return err
	}

	now := time.Now().Unix()
	r.entries = make(map[string]*persistedPeerAddr, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		if strings.TrimSpace(row.PeerID) == "" || strings.TrimSpace(row.Addr) == "" {
			continue
		}
		if row.ExpiresAtUnix > 0 && row.ExpiresAtUnix <= now {
			continue
		}
		r.entries[row.PeerID+"|"+row.Addr] = row
	}
	return nil
}

func (r *peerRegistry) saveLocked() error {
	rows := make([]*persistedPeerAddr, 0, len(r.entries))
	for _, entry := range r.entries {
		rows = append(rows, entry)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].PeerID != rows[j].PeerID {
			return rows[i].PeerID < rows[j].PeerID
		}
		return rows[i].Addr < rows[j].Addr
	})

	if err := os.MkdirAll(filepath.Dir(r.path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(rows, "", "  ")
	if err != nil {
		return err
	}

	tmpPath := r.path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmpPath, r.path)
}

func (r *peerRegistry) rememberAddrs(peerID peer.ID, addrs []multiaddr.Multiaddr, source string, ttl time.Duration, success bool) error {
	if r == nil || peerID == "" || len(addrs) == 0 {
		return nil
	}

	now := time.Now()
	expiresAt := now.Add(ttl).Unix()

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.entries == nil {
		r.entries = make(map[string]*persistedPeerAddr)
	}

	for _, addr := range multiaddr.Unique(addrs) {
		if addr == nil {
			continue
		}
		key := peerRegistryKey(peerID, addr)
		entry := r.entries[key]
		if entry == nil {
			entry = &persistedPeerAddr{
				PeerID: peerID.String(),
				Addr:   addr.String(),
			}
			r.entries[key] = entry
		}
		entry.Source = source
		entry.LastSeenUnix = now.Unix()
		if expiresAt > entry.ExpiresAtUnix {
			entry.ExpiresAtUnix = expiresAt
		}
		if success {
			entry.LastSuccessAt = now.Unix()
			entry.FailureCount = 0
		}
	}

	return r.saveLocked()
}

func (r *peerRegistry) markFailure(peerID peer.ID, addrs []multiaddr.Multiaddr) error {
	if r == nil || peerID == "" || len(addrs) == 0 {
		return nil
	}

	now := time.Now().Unix()
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		key := peerRegistryKey(peerID, addr)
		entry := r.entries[key]
		if entry == nil {
			continue
		}
		entry.LastFailureAt = now
		entry.FailureCount++
	}

	return r.saveLocked()
}

func (r *peerRegistry) candidateAddrs(peerID peer.ID, limit int) []multiaddr.Multiaddr {
	if r == nil || peerID == "" || limit == 0 {
		return nil
	}

	now := time.Now().Unix()
	r.mu.Lock()
	defer r.mu.Unlock()

	type candidate struct {
		entry *persistedPeerAddr
		addr  multiaddr.Multiaddr
	}

	candidates := make([]candidate, 0)
	for key, entry := range r.entries {
		if entry == nil || entry.PeerID != peerID.String() {
			continue
		}
		if entry.ExpiresAtUnix > 0 && entry.ExpiresAtUnix <= now {
			delete(r.entries, key)
			continue
		}
		addr, err := multiaddr.NewMultiaddr(entry.Addr)
		if err != nil {
			delete(r.entries, key)
			continue
		}
		candidates = append(candidates, candidate{entry: entry, addr: addr})
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].entry.LastSuccessAt != candidates[j].entry.LastSuccessAt {
			return candidates[i].entry.LastSuccessAt > candidates[j].entry.LastSuccessAt
		}
		if candidates[i].entry.FailureCount != candidates[j].entry.FailureCount {
			return candidates[i].entry.FailureCount < candidates[j].entry.FailureCount
		}
		return candidates[i].entry.LastSeenUnix > candidates[j].entry.LastSeenUnix
	})

	if limit < 0 || limit > len(candidates) {
		limit = len(candidates)
	}
	result := make([]multiaddr.Multiaddr, 0, limit)
	for i := 0; i < limit; i++ {
		result = append(result, candidates[i].addr)
	}

	if err := r.saveLocked(); err != nil {
		fmt.Printf("[PeerRegistry] save after candidate cleanup failed: %v\n", err)
	}

	return multiaddr.Unique(result)
}
