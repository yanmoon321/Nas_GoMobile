package nasapp

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

var (
	errPeerResolverSourceNotFound             = errors.New("peer resolver source not found")
	errPeerResolverSourceUnavailable          = errors.New("peer resolver source unavailable")
	errPeerResolverSourceInvalid              = errors.New("peer resolver source returned invalid data")
	errPeerResolverPeerNotFound               = errors.New("peer not found")
	errPeerResolverDiscoveryUnavailable       = errors.New("peer discovery unavailable")
	errPeerResolverInvalidDiscovery           = errors.New("invalid peer discovery result")
	errPeerResolverAuthorityRejected          = errors.New("peer directory authority rejected")
	errPeerResolverPersistenceUnavailable     = errors.New("peer resolver persistence unavailable")
	errPeerResolverCapacity                   = errors.New("peer resolver capacity reached")
	errPeerResolverIdentifyGenerationOverflow = errors.New("peer resolver identify generation overflow")
)

const (
	defaultPeerResolverMaxStates     = 256
	defaultPeerResolverStateIdleTTL  = 10 * time.Minute
	defaultPeerResolverSourceTimeout = 5 * time.Second
)

type peerResolverSourceQuery struct {
	observationEpoch uint64
	sourceVersion    uint64
}

type peerResolverSourceResult struct {
	record        ResolvedPeerRecord
	identifyScope *identifyCommitScope
}

type peerResolverSource interface {
	addressSource() peerAddressSource
	resolve(context.Context, peer.ID, peerResolverSourceQuery) (peerResolverSourceResult, error)
}

type peerRecordTombstoneRepository interface {
	load(peer.ID) (peerRecordTombstone, bool, error)
	save(peerRecordTombstone) error
}

type peerResolverConfig struct {
	tombstones       peerRecordTombstoneRepository
	sources          []peerResolverSource
	now              func() time.Time
	maxPeerStates    int
	peerStateIdleTTL time.Duration
	sourceTimeout    time.Duration
}

type peerResolutionSourceStatus string

const (
	peerResolutionSourceAccepted    peerResolutionSourceStatus = "accepted"
	peerResolutionSourceDuplicate   peerResolutionSourceStatus = "duplicate"
	peerResolutionSourceStale       peerResolutionSourceStatus = "stale"
	peerResolutionSourceNotFound    peerResolutionSourceStatus = "not_found"
	peerResolutionSourceUnavailable peerResolutionSourceStatus = "unavailable"
	peerResolutionSourceRejected    peerResolutionSourceStatus = "rejected"
)

type peerResolutionSourceAttempt struct {
	source   peerAddressSource
	status   peerResolutionSourceStatus
	decision peerRecordDecision
}

type peerResolution struct {
	dialSet  resolvedDialSet
	attempts []peerResolutionSourceAttempt
	cacheHit bool
}

type peerResolver struct {
	mu                 sync.Mutex
	tombstones         peerRecordTombstoneRepository
	sources            []peerResolverSource
	now                func() time.Time
	maxPeerStates      int
	peerStateIdleTTL   time.Duration
	sourceTimeout      time.Duration
	peers              map[peer.ID]*peerResolverPeerState
	identifyGeneration uint64
	identifyPoisoned   bool
}

type peerResolverPeerState struct {
	mu                 sync.Mutex
	records            *peerRecordSet
	initialized        bool
	persistencePending atomic.Bool
	sourceVersions     map[peerAddressSource]uint64
	inflight           *peerResolverCall
	lastAccess         time.Time
}

type peerResolverCall struct {
	done               chan struct{}
	cancel             context.CancelFunc
	waiters            int
	abandoned          bool
	result             peerResolution
	err                error
	identifyGeneration uint64
	identifyPoisoned   bool
}

func newPeerResolver(config peerResolverConfig) (*peerResolver, error) {
	if isNilResolverDependency(config.tombstones) || config.now == nil || len(config.sources) == 0 {
		return nil, errResolvedPeerRecordInvalid
	}
	if config.maxPeerStates == 0 {
		config.maxPeerStates = defaultPeerResolverMaxStates
	}
	if config.peerStateIdleTTL == 0 {
		config.peerStateIdleTTL = defaultPeerResolverStateIdleTTL
	}
	if config.sourceTimeout == 0 {
		config.sourceTimeout = defaultPeerResolverSourceTimeout
	}
	if config.maxPeerStates < 1 || config.peerStateIdleTTL < 0 || config.sourceTimeout < 0 {
		return nil, errResolvedPeerRecordInvalid
	}

	sources := append([]peerResolverSource(nil), config.sources...)
	seen := make(map[peerAddressSource]struct{}, len(sources))
	for _, source := range sources {
		if isNilResolverDependency(source) || !isPeerResolverSource(source.addressSource()) {
			return nil, errResolvedPeerRecordInvalid
		}
		if _, duplicate := seen[source.addressSource()]; duplicate {
			return nil, fmt.Errorf("%w: duplicate resolver source %s", errResolvedPeerRecordInvalid, source.addressSource())
		}
		seen[source.addressSource()] = struct{}{}
	}
	sort.SliceStable(sources, func(i, j int) bool {
		return peerResolverSourcePriority(sources[i].addressSource()) < peerResolverSourcePriority(sources[j].addressSource())
	})
	return &peerResolver{
		tombstones:         config.tombstones,
		sources:            sources,
		now:                config.now,
		maxPeerStates:      config.maxPeerStates,
		peerStateIdleTTL:   config.peerStateIdleTTL,
		sourceTimeout:      config.sourceTimeout,
		peers:              make(map[peer.ID]*peerResolverPeerState),
		identifyGeneration: 1,
	}, nil
}

func isPeerResolverSource(source peerAddressSource) bool {
	return source == peerAddressSourceDirectory || source == peerAddressSourceIdentify ||
		source == peerAddressSourceDHT || source == peerAddressSourceLegacy
}

func peerResolverSourcePriority(source peerAddressSource) int {
	switch source {
	case peerAddressSourceDirectory:
		return 0
	case peerAddressSourceIdentify:
		return 1
	case peerAddressSourceDHT:
		return 2
	case peerAddressSourceLegacy:
		return 3
	default:
		return 4
	}
}

func (r *peerResolver) resolve(ctx context.Context, target peer.ID) (peerResolution, error) {
	if ctx == nil {
		return peerResolution{}, errResolvedPeerRecordInvalid
	}
	if err := ctx.Err(); err != nil {
		return peerResolution{}, err
	}
	if _, err := peer.IDFromBytes([]byte(target)); err != nil {
		return peerResolution{}, fmt.Errorf("%w: invalid target peer ID", errResolvedPeerRecordInvalid)
	}
	for {
		state, call, err := r.joinOrStartCall(ctx, target, r.now())
		if err != nil {
			return peerResolution{}, err
		}
		result, resolveErr, abandoned := waitForPeerResolverCall(ctx, r, state, call)
		if abandoned && ctx.Err() == nil {
			continue
		}
		return result, resolveErr
	}
}

func (r *peerResolver) joinOrStartCall(ctx context.Context, target peer.ID, now time.Time) (*peerResolverPeerState, *peerResolverCall, error) {
	r.mu.Lock()
	state := r.peers[target]
	if state == nil {
		if len(r.peers) >= r.maxPeerStates {
			r.evictIdlePeerStatesLocked(now)
		}
		if len(r.peers) >= r.maxPeerStates {
			r.mu.Unlock()
			return nil, nil, errPeerResolverCapacity
		}
		state = &peerResolverPeerState{
			sourceVersions: make(map[peerAddressSource]uint64),
		}
		r.peers[target] = state
	}
	state.lastAccess = now
	state.mu.Lock()
	if state.inflight != nil {
		state.inflight.waiters++
		call := state.inflight
		state.mu.Unlock()
		r.mu.Unlock()
		return state, call, nil
	}
	operationContext, cancel := context.WithCancel(context.WithoutCancel(ctx))
	call := &peerResolverCall{
		done:               make(chan struct{}),
		cancel:             cancel,
		waiters:            1,
		identifyGeneration: r.identifyGeneration,
		identifyPoisoned:   r.identifyPoisoned,
	}
	state.inflight = call
	state.mu.Unlock()
	r.mu.Unlock()
	go r.runCall(operationContext, target, state, call)
	return state, call, nil
}

func waitForPeerResolverCall(ctx context.Context, resolver *peerResolver, state *peerResolverPeerState, call *peerResolverCall) (peerResolution, error, bool) {
	select {
	case <-call.done:
		resolver.mu.Lock()
		state.mu.Lock()
		result, err := call.result, call.err
		abandoned := call.abandoned || call.identifyGeneration != resolver.identifyGeneration ||
			call.identifyPoisoned != resolver.identifyPoisoned
		state.mu.Unlock()
		resolver.mu.Unlock()
		return result, err, abandoned
	case <-ctx.Done():
		state.mu.Lock()
		if call.waiters > 0 {
			call.waiters--
		}
		if call.waiters == 0 && state.inflight == call {
			call.abandoned = true
			call.cancel()
		}
		state.mu.Unlock()
		return peerResolution{}, ctx.Err(), false
	}
}

func (r *peerResolver) runCall(ctx context.Context, target peer.ID, state *peerResolverPeerState, call *peerResolverCall) {
	result, err := r.resolveOnce(ctx, target, state, call)
	state.mu.Lock()
	call.result = result
	call.err = err
	if state.inflight == call {
		state.inflight = nil
	}
	close(call.done)
	state.mu.Unlock()
	call.cancel()
}

func (r *peerResolver) resolveOnce(ctx context.Context, target peer.ID, state *peerResolverPeerState, call *peerResolverCall) (peerResolution, error) {
	if err := r.initializePeerState(state, target); err != nil {
		return peerResolution{}, joinPeerResolverError(errPeerResolverPersistenceUnavailable, err)
	}
	if state.persistencePending.Load() {
		if err := r.tombstones.save(state.records.tombstone()); err != nil {
			return peerResolution{}, joinPeerResolverError(errPeerResolverPersistenceUnavailable, err)
		}
		state.persistencePending.Store(false)
	}
	if cached := state.records.acceptedDialSet(r.now()); len(cached.candidates) > 0 {
		return peerResolution{dialSet: cached, cacheHit: true}, nil
	}

	result := peerResolution{}
	anyUnavailable := false
	anyRejected := false
	for _, source := range r.sources {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		addressSource := source.addressSource()
		if addressSource != peerAddressSourceDirectory && state.records.tombstone().Conflicted {
			return result, errPeerResolverAuthorityRejected
		}
		state.sourceVersions[addressSource]++
		query := peerResolverSourceQuery{
			observationEpoch: state.records.observationEpoch(),
			sourceVersion:    state.sourceVersions[addressSource],
		}

		sourceContext := ctx
		cancelSource := func() {}
		if r.sourceTimeout > 0 {
			sourceContext, cancelSource = context.WithTimeout(ctx, r.sourceTimeout)
		}
		sourceResult, sourceErr := source.resolve(sourceContext, target, query)
		sourceContextErr := sourceContext.Err()
		cancelSource()
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if sourceErr != nil && errors.Is(sourceErr, errPeerResolverSourceInvalid) {
			if terminal := recordPeerResolverSourceFailure(&result, addressSource, sourceErr, &anyUnavailable, &anyRejected); terminal != nil {
				return result, terminal
			}
			continue
		}
		if sourceContextErr != nil {
			anyUnavailable = true
			result.attempts = append(result.attempts, sourceAttempt(addressSource, peerResolutionSourceUnavailable, 0))
			continue
		}
		if sourceErr != nil {
			if terminal := recordPeerResolverSourceFailure(&result, addressSource, sourceErr, &anyUnavailable, &anyRejected); terminal != nil {
				return result, terminal
			}
			continue
		}
		record := sourceResult.record
		if addressSource == peerAddressSourceIdentify && sourceResult.identifyScope == nil {
			if terminal := recordPeerResolverSourceFailure(&result, addressSource, errPeerResolverSourceInvalid, &anyUnavailable, &anyRejected); terminal != nil {
				return result, terminal
			}
			continue
		}
		if addressSource != peerAddressSourceIdentify && sourceResult.identifyScope != nil {
			if terminal := recordPeerResolverSourceFailure(&result, addressSource, errPeerResolverSourceInvalid, &anyUnavailable, &anyRejected); terminal != nil {
				return result, terminal
			}
			continue
		}

		if !recordMatchesSourceQuery(record, addressSource, query) {
			result.attempts = append(result.attempts, sourceAttempt(addressSource, peerResolutionSourceRejected, 0))
			if addressSource == peerAddressSourceDirectory {
				return result, errPeerResolverAuthorityRejected
			}
			anyRejected = true
			continue
		}

		var decision peerRecordDecision
		var acceptErr error
		if sourceResult.identifyScope != nil {
			scopeContext := ctx
			cancelScope := func() {}
			if r.sourceTimeout > 0 {
				scopeContext, cancelScope = context.WithTimeout(ctx, r.sourceTimeout)
			}
			acceptRan := false
			scopeErr := sourceResult.identifyScope.run(scopeContext, func() error {
				r.mu.Lock()
				state.mu.Lock()
				defer state.mu.Unlock()
				defer r.mu.Unlock()
				if call == nil || call.abandoned || r.identifyPoisoned || call.identifyGeneration != r.identifyGeneration {
					return errPeerResolverSourceUnavailable
				}
				acceptRan = true
				decision, acceptErr = state.records.accept(record, r.now())
				return acceptErr
			})
			cancelScope()
			if !acceptRan {
				if err := ctx.Err(); err != nil {
					return result, err
				}
				scopeErr = classifyIdentifyCommitScopeError(scopeErr)
				if terminal := recordPeerResolverSourceFailure(&result, addressSource, scopeErr, &anyUnavailable, &anyRejected); terminal != nil {
					return result, terminal
				}
				continue
			}
		} else {
			decision, acceptErr = state.records.accept(record, r.now())
		}
		if acceptErr != nil {
			result.attempts = append(result.attempts, sourceAttempt(addressSource, peerResolutionSourceRejected, 0))
			if addressSource == peerAddressSourceDirectory {
				if errors.Is(acceptErr, errResolvedPeerRecordConflict) {
					state.persistencePending.Store(true)
					if err := r.tombstones.save(state.records.tombstone()); err != nil {
						return result, joinPeerResolverError(errPeerResolverPersistenceUnavailable, err)
					}
					state.persistencePending.Store(false)
				}
				return result, joinPeerResolverError(errPeerResolverAuthorityRejected, acceptErr)
			}
			anyRejected = true
			continue
		}

		status := resolutionStatusForDecision(decision)
		result.attempts = append(result.attempts, sourceAttempt(addressSource, status, decision))
		if addressSource == peerAddressSourceDirectory && (decision == peerRecordAccepted || decision == peerRecordReplaced) {
			state.persistencePending.Store(true)
			if err := r.tombstones.save(state.records.tombstone()); err != nil {
				return result, joinPeerResolverError(errPeerResolverPersistenceUnavailable, err)
			}
			state.persistencePending.Store(false)
		}
		result.dialSet = state.records.acceptedDialSet(r.now())
		if len(result.dialSet.candidates) > 0 {
			return result, nil
		}
		if addressSource == peerAddressSourceDirectory && decision == peerRecordStale {
			return result, errPeerResolverAuthorityRejected
		}
	}

	if state.records.tombstone().Conflicted {
		return result, errPeerResolverAuthorityRejected
	}
	if anyRejected {
		return result, errPeerResolverInvalidDiscovery
	}
	if anyUnavailable {
		return result, errPeerResolverDiscoveryUnavailable
	}
	return result, errPeerResolverPeerNotFound
}

func (r *peerResolver) invalidateIdentifyCandidates() (int, error) {
	if r == nil {
		return 0, errResolvedPeerRecordInvalid
	}
	var cancels []context.CancelFunc
	removed := 0
	r.mu.Lock()
	var generationErr error
	if r.identifyPoisoned || r.identifyGeneration == math.MaxUint64 {
		r.identifyPoisoned = true
		generationErr = errPeerResolverIdentifyGenerationOverflow
	} else {
		r.identifyGeneration++
	}
	for _, state := range r.peers {
		state.mu.Lock()
		if state.initialized && state.records != nil && state.records.invalidateIdentifyCandidate() {
			removed++
		}
		if call := state.inflight; call != nil && (call.identifyGeneration != r.identifyGeneration || call.identifyPoisoned != r.identifyPoisoned) {
			call.abandoned = true
			if call.cancel != nil {
				cancels = append(cancels, call.cancel)
			}
		}
		state.mu.Unlock()
	}
	r.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return removed, generationErr
}

func classifyIdentifyCommitScopeError(err error) error {
	switch {
	case errors.Is(err, errIdentifyNetworkRoundStale),
		errors.Is(err, errIdentifyNetworkRoundUnavailable),
		errors.Is(err, errPeerResolverSourceUnavailable),
		errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded):
		return errors.Join(errPeerResolverSourceUnavailable, err)
	default:
		return errors.Join(errPeerResolverSourceInvalid, err)
	}
}

func recordPeerResolverSourceFailure(
	result *peerResolution,
	source peerAddressSource,
	sourceErr error,
	anyUnavailable *bool,
	anyRejected *bool,
) error {
	switch {
	case errors.Is(sourceErr, errPeerResolverSourceInvalid):
		result.attempts = append(result.attempts, sourceAttempt(source, peerResolutionSourceRejected, 0))
		if source == peerAddressSourceDirectory {
			return joinPeerResolverError(errPeerResolverAuthorityRejected, sourceErr)
		}
		*anyRejected = true
	case errors.Is(sourceErr, errPeerResolverSourceUnavailable),
		errors.Is(sourceErr, context.Canceled),
		errors.Is(sourceErr, context.DeadlineExceeded):
		*anyUnavailable = true
		result.attempts = append(result.attempts, sourceAttempt(source, peerResolutionSourceUnavailable, 0))
	case errors.Is(sourceErr, errPeerResolverSourceNotFound):
		result.attempts = append(result.attempts, sourceAttempt(source, peerResolutionSourceNotFound, 0))
	default:
		if source == peerAddressSourceDirectory {
			result.attempts = append(result.attempts, sourceAttempt(source, peerResolutionSourceRejected, 0))
			return joinPeerResolverError(errPeerResolverAuthorityRejected, sourceErr)
		}
		*anyUnavailable = true
		result.attempts = append(result.attempts, sourceAttempt(source, peerResolutionSourceUnavailable, 0))
	}
	return nil
}

func sourceAttempt(source peerAddressSource, status peerResolutionSourceStatus, decision peerRecordDecision) peerResolutionSourceAttempt {
	return peerResolutionSourceAttempt{source: source, status: status, decision: decision}
}

func resolutionStatusForDecision(decision peerRecordDecision) peerResolutionSourceStatus {
	switch decision {
	case peerRecordDuplicate:
		return peerResolutionSourceDuplicate
	case peerRecordStale:
		return peerResolutionSourceStale
	default:
		return peerResolutionSourceAccepted
	}
}

func recordMatchesSourceQuery(record ResolvedPeerRecord, source peerAddressSource, query peerResolverSourceQuery) bool {
	if record.source != source {
		return false
	}
	if source == peerAddressSourceDirectory {
		return true
	}
	return record.resolverEpoch == query.observationEpoch && record.sourceVersion == query.sourceVersion
}

func joinPeerResolverError(kind, cause error) error {
	if cause == nil {
		return kind
	}
	return errors.Join(kind, cause)
}

func (r *peerResolver) evictIdlePeerStatesLocked(now time.Time) {
	for target, state := range r.peers {
		if now.Sub(state.lastAccess) < r.peerStateIdleTTL {
			continue
		}
		state.mu.Lock()
		idle := state.inflight == nil && !state.persistencePending.Load()
		state.mu.Unlock()
		if idle {
			delete(r.peers, target)
		}
	}
}

func (r *peerResolver) initializePeerState(state *peerResolverPeerState, target peer.ID) error {
	state.mu.Lock()
	if state.initialized {
		state.mu.Unlock()
		return nil
	}
	state.mu.Unlock()
	tombstone, found, err := r.tombstones.load(target)
	if err != nil {
		return err
	}
	var records *peerRecordSet
	if found {
		records, err = newPeerRecordSetFromTombstone(target, tombstone)
		if err != nil {
			return err
		}
	} else {
		records = newPeerRecordSet(target)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.initialized {
		return nil
	}
	state.records = records
	state.initialized = true
	return nil
}
