package nasapp

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

var (
	errResolvedPeerRecordInvalid      = errors.New("invalid resolved peer record")
	errResolvedPeerRecordIntegrity    = errors.New("resolved peer record integrity is not verified")
	errResolvedPeerRecordPeerMismatch = errors.New("resolved peer record peer mismatch")
	errResolvedPeerRecordConflict     = errors.New("resolved peer record version conflict")
	errResolvedPeerRecordExpired      = errors.New("resolved peer record expired")
)

type peerAddressSource string

const (
	peerAddressSourceDirectory peerAddressSource = "directory"
	peerAddressSourceIdentify  peerAddressSource = "identify"
	peerAddressSourceDHT       peerAddressSource = "dht"
	peerAddressSourceLegacy    peerAddressSource = "legacy"
)

type directoryRecordIntegrity uint8

const (
	directoryRecordIntegrityUnknown directoryRecordIntegrity = iota
	directoryRecordIntegrityVerified
)

type peerRecordDecision uint8

const (
	peerRecordAccepted peerRecordDecision = iota + 1
	peerRecordReplaced
	peerRecordDuplicate
	peerRecordStale
)

type peerRecordPolicy struct {
	maxClockSkew      time.Duration
	maxDirectoryTTL   time.Duration
	maxObservationTTL map[peerAddressSource]time.Duration
	maxAddresses      int
	maxDialCandidates int
}

const (
	maxResolvedPeerRecordRawAddresses = 32
	maxResolvedPeerRecordAddressBytes = 16 * 1024
	peerRecordTombstoneSchema         = 1
	peerRecordDigestAlgorithm         = "sha256-v1"
)

func defaultPeerRecordPolicy() peerRecordPolicy {
	return peerRecordPolicy{
		maxClockSkew:      30 * time.Second,
		maxDirectoryTTL:   5 * time.Minute,
		maxAddresses:      32,
		maxDialCandidates: 64,
		maxObservationTTL: map[peerAddressSource]time.Duration{
			peerAddressSourceIdentify: 2 * time.Minute,
			peerAddressSourceDHT:      time.Minute,
			peerAddressSourceLegacy:   30 * time.Second,
		},
	}
}

// ResolvedPeerRecord keeps trust and lifetime metadata beside dial addresses.
type ResolvedPeerRecord struct {
	peerID             peer.ID
	declaredPeerID     peer.ID
	addrs              []ma.Multiaddr
	source             peerAddressSource
	targetNetworkEpoch uint64
	recordVersion      uint64
	resolverEpoch      uint64
	sourceVersion      uint64
	issuedAt           time.Time
	observedAt         time.Time
	expiresAt          time.Time
	integrity          directoryRecordIntegrity
}

func newDirectoryResolvedPeerRecord(
	target peer.ID,
	addrs []ma.Multiaddr,
	epoch uint64,
	version uint64,
	issuedAt time.Time,
	expiresAt time.Time,
	integrity directoryRecordIntegrity,
) (ResolvedPeerRecord, error) {
	if epoch == 0 || version == 0 || issuedAt.IsZero() || !expiresAt.After(issuedAt) {
		return ResolvedPeerRecord{}, errResolvedPeerRecordInvalid
	}
	if integrity != directoryRecordIntegrityVerified {
		return ResolvedPeerRecord{}, errResolvedPeerRecordIntegrity
	}
	normalized, err := normalizeResolvedPeerAddrs(target, addrs)
	if err != nil {
		return ResolvedPeerRecord{}, err
	}
	return ResolvedPeerRecord{
		peerID:             target,
		declaredPeerID:     target,
		addrs:              normalized,
		source:             peerAddressSourceDirectory,
		targetNetworkEpoch: epoch,
		recordVersion:      version,
		issuedAt:           issuedAt,
		expiresAt:          expiresAt,
		integrity:          integrity,
	}, nil
}

func newObservedResolvedPeerRecord(
	expectedTarget peer.ID,
	declaredPeer peer.ID,
	addrs []ma.Multiaddr,
	source peerAddressSource,
	resolverEpoch uint64,
	sourceVersion uint64,
	observedAt time.Time,
	expiresAt time.Time,
) (ResolvedPeerRecord, error) {
	if declaredPeer != expectedTarget {
		return ResolvedPeerRecord{}, errResolvedPeerRecordPeerMismatch
	}
	if source != peerAddressSourceIdentify && source != peerAddressSourceDHT && source != peerAddressSourceLegacy {
		return ResolvedPeerRecord{}, errResolvedPeerRecordInvalid
	}
	if resolverEpoch == 0 || sourceVersion == 0 || observedAt.IsZero() || !expiresAt.After(observedAt) {
		return ResolvedPeerRecord{}, errResolvedPeerRecordInvalid
	}
	normalized, err := normalizeResolvedPeerAddrs(expectedTarget, addrs)
	if err != nil {
		return ResolvedPeerRecord{}, err
	}
	return ResolvedPeerRecord{
		peerID:         expectedTarget,
		declaredPeerID: declaredPeer,
		addrs:          normalized,
		source:         source,
		resolverEpoch:  resolverEpoch,
		sourceVersion:  sourceVersion,
		observedAt:     observedAt,
		expiresAt:      expiresAt,
	}, nil
}

func normalizeResolvedPeerAddrs(target peer.ID, addrs []ma.Multiaddr) ([]ma.Multiaddr, error) {
	if target == "" {
		return nil, errResolvedPeerRecordInvalid
	}
	if _, err := peer.IDFromBytes([]byte(target)); err != nil {
		return nil, fmt.Errorf("%w: invalid target peer ID", errResolvedPeerRecordInvalid)
	}
	if len(addrs) == 0 || len(addrs) > maxResolvedPeerRecordRawAddresses {
		return nil, errResolvedPeerRecordInvalid
	}

	byValue := make(map[string]ma.Multiaddr, len(addrs))
	totalBytes := 0
	for _, addr := range addrs {
		if len(addr) == 0 {
			return nil, errResolvedPeerRecordInvalid
		}
		totalBytes += len(addr.Bytes())
		if totalBytes > maxResolvedPeerRecordAddressBytes {
			return nil, fmt.Errorf("%w: address payload too large", errResolvedPeerRecordInvalid)
		}
		copyAddr, err := ma.NewMultiaddrBytes(addr.Bytes())
		if err != nil {
			return nil, fmt.Errorf("%w: invalid multiaddr", errResolvedPeerRecordInvalid)
		}
		transport, finalComponent := ma.SplitLast(copyAddr)
		if finalComponent != nil && finalComponent.Protocol().Code == ma.P_P2P {
			addressedPeer := peer.ID(finalComponent.RawValue())
			if addressedPeer != target {
				return nil, fmt.Errorf("%w: address belongs to %s", errResolvedPeerRecordPeerMismatch, addressedPeer)
			}
			if len(transport) == 0 {
				return nil, errResolvedPeerRecordInvalid
			}
			copyAddr = transport
		}
		if !isSupportedResolvedDialAddr(copyAddr) {
			return nil, fmt.Errorf("%w: unsupported dial address", errResolvedPeerRecordInvalid)
		}
		byValue[copyAddr.String()] = copyAddr
	}

	keys := make([]string, 0, len(byValue))
	for value := range byValue {
		keys = append(keys, value)
	}
	sort.Strings(keys)
	result := make([]ma.Multiaddr, 0, len(keys))
	for _, value := range keys {
		result = append(result, byValue[value])
	}
	return result, nil
}

func isSupportedResolvedDialAddr(addr ma.Multiaddr) bool {
	hasHost := false
	hasTCP := false
	hasUDP := false
	hasQUIC := false
	componentCount := 0
	p2pIndex := -1
	p2pCount := 0
	circuitIndex := -1
	circuitCount := 0
	ma.ForEach(addr, func(component ma.Component) bool {
		index := componentCount
		componentCount++
		switch component.Protocol().Code {
		case ma.P_IP4, ma.P_IP6, ma.P_DNS, ma.P_DNS4, ma.P_DNS6, ma.P_DNSADDR:
			hasHost = true
		case ma.P_TCP:
			hasTCP = true
		case ma.P_UDP:
			hasUDP = true
		case ma.P_QUIC_V1:
			hasQUIC = true
		case ma.P_P2P:
			p2pIndex = index
			p2pCount++
		case ma.P_CIRCUIT:
			circuitIndex = index
			circuitCount++
		}
		return true
	})
	if !hasHost {
		return false
	}
	transportSupported := hasTCP || (hasUDP && hasQUIC)
	if !transportSupported {
		return false
	}
	if p2pCount == 0 && circuitCount == 0 {
		return true
	}
	return p2pCount == 1 && circuitCount == 1 &&
		p2pIndex == componentCount-2 && circuitIndex == componentCount-1
}

type storedResolvedPeerRecord struct {
	record  ResolvedPeerRecord
	retired bool
}

type peerRecordTombstone struct {
	Schema        int    `json:"schema"`
	Digest        string `json:"digest"`
	PeerID        string `json:"peerId"`
	Epoch         uint64 `json:"epoch"`
	Version       uint64 `json:"version"`
	PayloadDigest string `json:"payloadDigest"`
	Conflicted    bool   `json:"conflicted"`
}

type peerRecordFloor struct {
	exists        bool
	epoch         uint64
	version       uint64
	payloadDigest string
	conflicted    bool
}

type peerRecordSet struct {
	mu               sync.Mutex
	peerID           peer.ID
	policy           peerRecordPolicy
	observationRound uint64
	directory        *storedResolvedPeerRecord
	candidates       map[peerAddressSource]*storedResolvedPeerRecord
	floor            peerRecordFloor
}

func newPeerRecordSet(target peer.ID) *peerRecordSet {
	return newPeerRecordSetWithPolicy(target, defaultPeerRecordPolicy())
}

func newPeerRecordSetWithPolicy(target peer.ID, policy peerRecordPolicy) *peerRecordSet {
	policy = clonePeerRecordPolicy(policy)
	return &peerRecordSet{
		peerID:           target,
		policy:           policy,
		observationRound: 1,
		candidates:       make(map[peerAddressSource]*storedResolvedPeerRecord),
	}
}

func newPeerRecordSetFromTombstone(target peer.ID, tombstone peerRecordTombstone) (*peerRecordSet, error) {
	return newPeerRecordSetFromTombstoneWithPolicy(target, tombstone, defaultPeerRecordPolicy())
}

func newPeerRecordSetFromTombstoneWithPolicy(target peer.ID, tombstone peerRecordTombstone, policy peerRecordPolicy) (*peerRecordSet, error) {
	if tombstone.Schema != peerRecordTombstoneSchema || tombstone.Digest != peerRecordDigestAlgorithm ||
		tombstone.PeerID != target.String() || tombstone.Epoch == 0 || tombstone.Version == 0 {
		return nil, errResolvedPeerRecordInvalid
	}
	if _, err := hex.DecodeString(tombstone.PayloadDigest); err != nil || len(tombstone.PayloadDigest) != sha256.Size*2 {
		return nil, errResolvedPeerRecordInvalid
	}
	set := newPeerRecordSetWithPolicy(target, policy)
	set.floor = peerRecordFloor{
		exists:        true,
		epoch:         tombstone.Epoch,
		version:       tombstone.Version,
		payloadDigest: tombstone.PayloadDigest,
		conflicted:    tombstone.Conflicted,
	}
	return set, nil
}

func clonePeerRecordPolicy(policy peerRecordPolicy) peerRecordPolicy {
	cloned := policy
	cloned.maxObservationTTL = make(map[peerAddressSource]time.Duration, len(policy.maxObservationTTL))
	for source, ttl := range policy.maxObservationTTL {
		cloned.maxObservationTTL[source] = ttl
	}
	return cloned
}

func (s *peerRecordSet) observationEpoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.observationRound
}

func (s *peerRecordSet) tombstone() peerRecordTombstone {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.floor.exists {
		return peerRecordTombstone{Schema: peerRecordTombstoneSchema, Digest: peerRecordDigestAlgorithm, PeerID: s.peerID.String()}
	}
	return peerRecordTombstone{
		Schema:        peerRecordTombstoneSchema,
		Digest:        peerRecordDigestAlgorithm,
		PeerID:        s.peerID.String(),
		Epoch:         s.floor.epoch,
		Version:       s.floor.version,
		PayloadDigest: s.floor.payloadDigest,
		Conflicted:    s.floor.conflicted,
	}
}

func (s *peerRecordSet) accept(record ResolvedPeerRecord, now time.Time) (peerRecordDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if record.peerID != s.peerID || record.declaredPeerID != s.peerID {
		return 0, errResolvedPeerRecordPeerMismatch
	}
	if !record.expiresAt.After(now) {
		return 0, errResolvedPeerRecordExpired
	}
	if err := s.validatePolicy(record, now); err != nil {
		return 0, err
	}
	if record.source == peerAddressSourceDirectory {
		return s.acceptDirectory(record)
	}
	return s.acceptCandidate(record)
}

func (s *peerRecordSet) validatePolicy(record ResolvedPeerRecord, now time.Time) error {
	if len(record.addrs) == 0 || len(record.addrs) > s.policy.maxAddresses {
		return fmt.Errorf("%w: address count outside policy", errResolvedPeerRecordInvalid)
	}
	recordTime := record.observedAt
	maxTTL, exists := s.policy.maxObservationTTL[record.source]
	if record.source == peerAddressSourceDirectory {
		recordTime = record.issuedAt
		maxTTL = s.policy.maxDirectoryTTL
		exists = true
	}
	if !exists || recordTime.After(now.Add(s.policy.maxClockSkew)) {
		return fmt.Errorf("%w: record source or time outside policy", errResolvedPeerRecordInvalid)
	}
	if maxTTL <= 0 || record.expiresAt.Sub(recordTime) > maxTTL {
		return fmt.Errorf("%w: record TTL outside policy", errResolvedPeerRecordInvalid)
	}
	return nil
}

func (s *peerRecordSet) acceptDirectory(record ResolvedPeerRecord) (peerRecordDecision, error) {
	if record.integrity != directoryRecordIntegrityVerified || record.targetNetworkEpoch == 0 || record.recordVersion == 0 {
		return 0, errResolvedPeerRecordIntegrity
	}
	digest := resolvedPeerRecordDigest(record)
	if s.floor.exists {
		if record.targetNetworkEpoch < s.floor.epoch ||
			(record.targetNetworkEpoch == s.floor.epoch && record.recordVersion < s.floor.version) {
			return peerRecordStale, nil
		}
		if record.targetNetworkEpoch == s.floor.epoch && record.recordVersion == s.floor.version {
			if s.floor.conflicted {
				return 0, errResolvedPeerRecordConflict
			}
			if digest == s.floor.payloadDigest {
				return peerRecordDuplicate, nil
			}
			s.floor.conflicted = true
			if s.directory != nil {
				s.directory.retired = true
			}
			return 0, errResolvedPeerRecordConflict
		}
	}

	decision := peerRecordAccepted
	if s.floor.exists {
		decision = peerRecordReplaced
	}
	if !s.floor.exists || record.targetNetworkEpoch > s.floor.epoch {
		s.observationRound++
		clear(s.candidates)
	}
	s.floor = peerRecordFloor{
		exists:        true,
		epoch:         record.targetNetworkEpoch,
		version:       record.recordVersion,
		payloadDigest: digest,
	}
	s.directory = &storedResolvedPeerRecord{record: cloneResolvedPeerRecord(record)}
	return decision, nil
}

func marshalPeerRecordTombstone(tombstone peerRecordTombstone) ([]byte, error) {
	return json.Marshal(tombstone)
}

func unmarshalPeerRecordTombstone(data []byte) (peerRecordTombstone, error) {
	var tombstone peerRecordTombstone
	if err := json.Unmarshal(data, &tombstone); err != nil {
		return peerRecordTombstone{}, err
	}
	return tombstone, nil
}

func (s *peerRecordSet) acceptCandidate(record ResolvedPeerRecord) (peerRecordDecision, error) {
	if record.source != peerAddressSourceIdentify && record.source != peerAddressSourceDHT && record.source != peerAddressSourceLegacy {
		return 0, errResolvedPeerRecordInvalid
	}
	if record.resolverEpoch != s.observationRound {
		return peerRecordStale, nil
	}
	current, exists := s.candidates[record.source]
	if exists {
		if record.sourceVersion < current.record.sourceVersion {
			return peerRecordStale, nil
		}
		if record.sourceVersion == current.record.sourceVersion {
			if resolvedPeerRecordsEqual(record, current.record) {
				return peerRecordDuplicate, nil
			}
			return 0, errResolvedPeerRecordConflict
		}
	}
	s.candidates[record.source] = &storedResolvedPeerRecord{record: cloneResolvedPeerRecord(record)}
	if exists {
		return peerRecordReplaced, nil
	}
	return peerRecordAccepted, nil
}

func (s *peerRecordSet) invalidateIdentifyCandidate() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.candidates[peerAddressSourceIdentify]; !exists {
		return false
	}
	delete(s.candidates, peerAddressSourceIdentify)
	return true
}

type resolvedDialCandidate struct {
	addr      ma.Multiaddr
	source    peerAddressSource
	expiresAt time.Time
}

type resolvedDialSet struct {
	peerID     peer.ID
	candidates []resolvedDialCandidate
}

func (s resolvedDialSet) addrInfo() peer.AddrInfo {
	result := peer.AddrInfo{ID: s.peerID, Addrs: make([]ma.Multiaddr, 0, len(s.candidates))}
	for _, candidate := range s.candidates {
		copyAddr, err := ma.NewMultiaddrBytes(candidate.addr.Bytes())
		if err == nil {
			result.Addrs = append(result.Addrs, copyAddr)
		}
	}
	return result
}

func (s *peerRecordSet) acceptedDialSet(now time.Time) resolvedDialSet {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := resolvedDialSet{peerID: s.peerID}
	if s.floor.conflicted {
		return result
	}
	seen := make(map[string]struct{})
	appendRecord := func(stored *storedResolvedPeerRecord) {
		if stored == nil || stored.retired {
			return
		}
		if !stored.record.expiresAt.After(now) {
			stored.retired = true
			return
		}
		for _, addr := range stored.record.addrs {
			if len(result.candidates) >= s.policy.maxDialCandidates {
				return
			}
			value := addr.String()
			if _, exists := seen[value]; exists {
				continue
			}
			copyAddr, err := ma.NewMultiaddrBytes(addr.Bytes())
			if err != nil {
				continue
			}
			seen[value] = struct{}{}
			result.candidates = append(result.candidates, resolvedDialCandidate{
				addr:      copyAddr,
				source:    stored.record.source,
				expiresAt: stored.record.expiresAt,
			})
		}
	}

	appendRecord(s.directory)
	for _, source := range []peerAddressSource{peerAddressSourceIdentify, peerAddressSourceDHT, peerAddressSourceLegacy} {
		appendRecord(s.candidates[source])
	}
	return result
}

func cloneResolvedPeerRecord(record ResolvedPeerRecord) ResolvedPeerRecord {
	cloned := record
	cloned.addrs = make([]ma.Multiaddr, 0, len(record.addrs))
	for _, addr := range record.addrs {
		copyAddr, err := ma.NewMultiaddrBytes(addr.Bytes())
		if err == nil {
			cloned.addrs = append(cloned.addrs, copyAddr)
		}
	}
	return cloned
}

func resolvedPeerRecordDigest(record ResolvedPeerRecord) string {
	parts := []string{
		record.peerID.String(),
		string(record.source),
		fmt.Sprint(record.targetNetworkEpoch),
		fmt.Sprint(record.recordVersion),
		record.issuedAt.UTC().Format(time.RFC3339Nano),
		record.expiresAt.UTC().Format(time.RFC3339Nano),
	}
	for _, addr := range record.addrs {
		parts = append(parts, addr.String())
	}
	digest := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(digest[:])
}

func resolvedPeerRecordsEqual(left, right ResolvedPeerRecord) bool {
	if left.peerID != right.peerID || left.declaredPeerID != right.declaredPeerID || left.source != right.source ||
		left.targetNetworkEpoch != right.targetNetworkEpoch || left.recordVersion != right.recordVersion ||
		left.resolverEpoch != right.resolverEpoch || left.sourceVersion != right.sourceVersion ||
		!left.issuedAt.Equal(right.issuedAt) || !left.observedAt.Equal(right.observedAt) ||
		!left.expiresAt.Equal(right.expiresAt) || left.integrity != right.integrity ||
		len(left.addrs) != len(right.addrs) {
		return false
	}
	for i := range left.addrs {
		if !left.addrs[i].Equal(right.addrs[i]) {
			return false
		}
	}
	return true
}
