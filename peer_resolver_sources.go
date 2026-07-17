package nasapp

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

const (
	maxDirectoryEnvelopeBytes = 64 * 1024
	maxDHTProviderResults     = 32
)

type directoryEnvelopeTransport interface {
	fetch(context.Context, peer.ID) ([]byte, error)
}

type verifiedDirectoryEnvelope struct {
	peerID             peer.ID
	addrs              []ma.Multiaddr
	targetNetworkEpoch uint64
	recordVersion      uint64
	issuedAt           time.Time
	expiresAt          time.Time
}

type directoryEnvelopeVerifier interface {
	verify(peer.ID, []byte) (verifiedDirectoryEnvelope, error)
}

type directoryResolverSource struct {
	transport directoryEnvelopeTransport
	verifier  directoryEnvelopeVerifier
}

func newDirectoryResolverSource(transport directoryEnvelopeTransport, verifier directoryEnvelopeVerifier) (*directoryResolverSource, error) {
	if isNilResolverDependency(transport) || isNilResolverDependency(verifier) {
		return nil, errResolvedPeerRecordInvalid
	}
	return &directoryResolverSource{transport: transport, verifier: verifier}, nil
}

func (*directoryResolverSource) addressSource() peerAddressSource {
	return peerAddressSourceDirectory
}

func (s *directoryResolverSource) resolve(ctx context.Context, target peer.ID, _ peerResolverSourceQuery) (peerResolverSourceResult, error) {
	envelope, err := s.transport.fetch(ctx, target)
	if err != nil {
		return peerResolverSourceResult{}, mapResolverSourceIOError(err)
	}
	if len(envelope) == 0 || len(envelope) > maxDirectoryEnvelopeBytes {
		return peerResolverSourceResult{}, fmt.Errorf("%w: directory envelope size", errPeerResolverSourceInvalid)
	}
	verified, err := s.verifier.verify(target, append([]byte(nil), envelope...))
	if err != nil {
		return peerResolverSourceResult{}, errors.Join(errPeerResolverSourceInvalid, err)
	}
	if verified.peerID != target {
		return peerResolverSourceResult{}, fmt.Errorf("%w: directory peer mismatch", errPeerResolverSourceInvalid)
	}
	record, err := newDirectoryResolvedPeerRecord(
		target,
		verified.addrs,
		verified.targetNetworkEpoch,
		verified.recordVersion,
		verified.issuedAt,
		verified.expiresAt,
		directoryRecordIntegrityVerified,
	)
	if err != nil {
		return peerResolverSourceResult{}, errors.Join(errPeerResolverSourceInvalid, err)
	}
	return peerResolverSourceResult{record: record}, nil
}

type identifyPeerSnapshot struct {
	peerID         peer.ID
	addrs          []ma.Multiaddr
	hostInstanceID string
	networkRound   uint64
	connectionID   string
	authenticated  bool
	observedAt     time.Time
	expiresAt      time.Time
}

type identifyObservationRound struct {
	hostInstanceID string
	networkRound   uint64
}

type identifyFreshSnapshotClient interface {
	currentRound() identifyObservationRound
	fresh(context.Context, peer.ID, identifyObservationRound) (identifyPeerSnapshot, error)
	commitScope(peer.ID, string, identifyObservationRound) (identifyCommitScope, error)
}

type identifyResolverSource struct {
	client identifyFreshSnapshotClient
}

func newIdentifyResolverSource(client identifyFreshSnapshotClient) (*identifyResolverSource, error) {
	if isNilResolverDependency(client) {
		return nil, errResolvedPeerRecordInvalid
	}
	return &identifyResolverSource{client: client}, nil
}

func (*identifyResolverSource) addressSource() peerAddressSource {
	return peerAddressSourceIdentify
}

func (s *identifyResolverSource) resolve(ctx context.Context, target peer.ID, query peerResolverSourceQuery) (peerResolverSourceResult, error) {
	round := s.client.currentRound()
	if round.hostInstanceID == "" || round.networkRound == 0 {
		return peerResolverSourceResult{}, errPeerResolverSourceUnavailable
	}
	snapshot, err := s.client.fresh(ctx, target, round)
	if err != nil {
		return peerResolverSourceResult{}, mapResolverSourceIOError(err)
	}
	if current := s.client.currentRound(); current != round {
		return peerResolverSourceResult{}, errPeerResolverSourceUnavailable
	}
	if snapshot.hostInstanceID != round.hostInstanceID || snapshot.networkRound != round.networkRound {
		return peerResolverSourceResult{}, fmt.Errorf("%w: identify observation round mismatch", errPeerResolverSourceInvalid)
	}
	if snapshot.peerID != target || snapshot.connectionID == "" || !snapshot.authenticated {
		return peerResolverSourceResult{}, fmt.Errorf("%w: identify identity evidence", errPeerResolverSourceInvalid)
	}
	record, err := newObservedResolvedPeerRecord(
		target,
		snapshot.peerID,
		snapshot.addrs,
		peerAddressSourceIdentify,
		query.observationEpoch,
		query.sourceVersion,
		snapshot.observedAt,
		snapshot.expiresAt,
	)
	if err != nil {
		return peerResolverSourceResult{}, errors.Join(errPeerResolverSourceInvalid, err)
	}
	scope, err := s.client.commitScope(target, snapshot.connectionID, round)
	if err != nil {
		return peerResolverSourceResult{}, mapResolverSourceIOError(err)
	}
	if !scope.matches(target, snapshot.connectionID, round) {
		return peerResolverSourceResult{}, fmt.Errorf("%w: identify commit scope mismatch", errPeerResolverSourceInvalid)
	}
	return peerResolverSourceResult{record: record, identifyScope: &scope}, nil
}

type dhtProviderBatch struct {
	providers []peer.AddrInfo
	complete  bool
}

type dhtProviderFinder interface {
	findProviders(context.Context, peer.ID) (dhtProviderBatch, error)
}

type dhtResolverSource struct {
	finder dhtProviderFinder
	now    func() time.Time
	ttl    time.Duration
}

func newDHTResolverSource(finder dhtProviderFinder, now func() time.Time, ttl time.Duration) (*dhtResolverSource, error) {
	if isNilResolverDependency(finder) || now == nil || ttl <= 0 || ttl > defaultPeerRecordPolicy().maxObservationTTL[peerAddressSourceDHT] {
		return nil, errResolvedPeerRecordInvalid
	}
	return &dhtResolverSource{finder: finder, now: now, ttl: ttl}, nil
}

func (*dhtResolverSource) addressSource() peerAddressSource {
	return peerAddressSourceDHT
}

func (s *dhtResolverSource) resolve(ctx context.Context, target peer.ID, query peerResolverSourceQuery) (peerResolverSourceResult, error) {
	batch, err := s.finder.findProviders(ctx, target)
	if err != nil {
		return peerResolverSourceResult{}, mapResolverSourceIOError(err)
	}
	providers := batch.providers
	if !batch.complete {
		return peerResolverSourceResult{}, fmt.Errorf("%w: incomplete DHT provider batch", errPeerResolverSourceInvalid)
	}
	if len(providers) == 0 {
		return peerResolverSourceResult{}, errPeerResolverSourceNotFound
	}
	if len(providers) > maxDHTProviderResults {
		return peerResolverSourceResult{}, fmt.Errorf("%w: DHT provider batch too large", errPeerResolverSourceInvalid)
	}
	addrs := make([]ma.Multiaddr, 0, len(providers))
	addressBytes := 0
	for _, provider := range providers {
		if provider.ID != target {
			return peerResolverSourceResult{}, fmt.Errorf("%w: DHT provider peer mismatch", errPeerResolverSourceInvalid)
		}
		if len(addrs)+len(provider.Addrs) > maxResolvedPeerRecordRawAddresses {
			return peerResolverSourceResult{}, fmt.Errorf("%w: DHT address batch too large", errPeerResolverSourceInvalid)
		}
		for _, addr := range provider.Addrs {
			addressBytes += len(addr.Bytes())
			if addressBytes > maxResolvedPeerRecordAddressBytes {
				return peerResolverSourceResult{}, fmt.Errorf("%w: DHT address bytes too large", errPeerResolverSourceInvalid)
			}
		}
		addrs = append(addrs, provider.Addrs...)
	}
	if len(addrs) == 0 {
		return peerResolverSourceResult{}, errPeerResolverSourceNotFound
	}
	observedAt := s.now()
	record, err := newObservedResolvedPeerRecord(
		target,
		target,
		addrs,
		peerAddressSourceDHT,
		query.observationEpoch,
		query.sourceVersion,
		observedAt,
		observedAt.Add(s.ttl),
	)
	if err != nil {
		return peerResolverSourceResult{}, errors.Join(errPeerResolverSourceInvalid, err)
	}
	return peerResolverSourceResult{record: record}, nil
}

func mapResolverSourceIOError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, errPeerResolverSourceNotFound) || errors.Is(err, errPeerResolverSourceUnavailable) ||
		errors.Is(err, errPeerResolverSourceInvalid) {
		return err
	}
	return errors.Join(errPeerResolverSourceUnavailable, err)
}

func isNilResolverDependency(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
