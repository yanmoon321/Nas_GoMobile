package nasapp

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

var (
	errPeerConnectionRegistryInvalid   = errors.New("peer connection registry request is invalid")
	errPeerConnectionRegistryCapacity  = errors.New("peer connection registry capacity reached")
	errPeerConnectionRegistryClosed    = errors.New("peer connection registry is closed")
	errPeerConnectionReleasePending    = errors.New("peer connection transport release is pending")
	errPeerConnectionProxyUnauthorized = errors.New("peer connection proxy capability is unauthorized")
)

const (
	defaultPeerConnectionRegistryMaxPeers          = 64
	defaultPeerConnectionRegistryMaxLeases         = 256
	defaultPeerConnectionRegistryMaxLeasesPerPeer  = 16
	defaultPeerConnectionRegistryMaxPermits        = 256
	defaultPeerConnectionRegistryMaxPermitsPerPeer = 32
	defaultPeerConnectionProxyCapabilityTTL        = 10 * time.Minute
	defaultPeerConnectionRegistryDialTimeout       = 10 * time.Second
	peerConnectionCapabilityEncodedLen             = 32
)

type peerConnectionPurpose string

const (
	peerConnectionPurposeNAS       peerConnectionPurpose = "nas"
	peerConnectionPurposeMailbox   peerConnectionPurpose = "mailbox"
	peerConnectionPurposeApp       peerConnectionPurpose = "app"
	peerConnectionPurposeBootstrap peerConnectionPurpose = "bootstrap"
)

type peerConnectionAcquireRequest struct {
	target    peer.ID
	purpose   peerConnectionPurpose
	requestID string
}

// peerConnectionLease is opaque to callers. leaseID is the unique release and
// refresh key; proxyCapability is independently scoped to request permits.
type peerConnectionLease struct {
	leaseID         string
	proxyCapability string
	target          peer.ID
	purpose         peerConnectionPurpose
	issuedAt        time.Time
	proxyExpiresAt  time.Time
}

type peerConnectionResolver interface {
	resolve(context.Context, peer.ID) (resolvedDialSet, error)
}

type peerConnectionDialer interface {
	connect(context.Context, resolvedDialSet) (peerConnectionTransportLease, error)
}

// peerConnectionTransportLease is created by the Host-owned dialer. Its
// release implementation may only retire the concrete transport it owns; a
// Registry must never use a peer-wide ClosePeer operation for lease release.
type peerConnectionTransportLease interface {
	release() error
}

type peerConnectionRedialableTransport interface {
	peerConnectionTransportLease
	isHealthy() bool
	redial(context.Context, resolvedDialSet) error
}

type peerConnectionRegistryConfig struct {
	resolver           peerConnectionResolver
	dialer             peerConnectionDialer
	now                func() time.Time
	maxPeers           int
	maxLeases          int
	maxLeasesPerPeer   int
	maxPermits         int
	maxPermitsPerPeer  int
	proxyCapabilityTTL time.Duration
	dialTimeout        time.Duration
}

// peerConnectionRegistry is Host-owned by construction through its dialer.
// It never owns Host lifecycle and emits no v1 transport/UI events.
type peerConnectionRegistry struct {
	resolver           peerConnectionResolver
	dialer             peerConnectionDialer
	now                func() time.Time
	maxPeers           int
	maxLeases          int
	maxLeasesPerPeer   int
	maxPermits         int
	maxPermitsPerPeer  int
	proxyCapabilityTTL time.Duration
	dialTimeout        time.Duration
	closeGate          chan struct{}

	mu              sync.Mutex
	closed          bool
	peers           map[peer.ID]*peerConnectionRegistryPeer
	leases          map[string]peer.ID
	pendingReleases map[string]peer.ID
	inFlightPermits int
}

type peerConnectionRegistryPeer struct {
	connected        bool
	dialing          *peerConnectionRegistryDial
	closing          chan struct{}
	transport        peerConnectionTransportLease
	pendingReleaseID string
	leases           map[string]peerConnectionLease
	requests         map[string]string
	inFlightPermits  int
	permitsDrained   chan struct{}
}

type peerConnectionProxyPermit struct {
	target   peer.ID
	purpose  peerConnectionPurpose
	protocol string
	once     sync.Once
	release  func()
}

func (p *peerConnectionProxyPermit) close() {
	if p == nil {
		return
	}
	p.once.Do(func() {
		if p.release != nil {
			p.release()
		}
	})
}

type peerConnectionRegistryDial struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	err     error
}

func newPeerConnectionRegistry(config peerConnectionRegistryConfig) (*peerConnectionRegistry, error) {
	if isNilResolverDependency(config.resolver) || isNilResolverDependency(config.dialer) || config.now == nil {
		return nil, errPeerConnectionRegistryInvalid
	}
	if config.maxPeers == 0 {
		config.maxPeers = defaultPeerConnectionRegistryMaxPeers
	}
	if config.maxLeases == 0 {
		config.maxLeases = defaultPeerConnectionRegistryMaxLeases
	}
	if config.maxLeasesPerPeer == 0 {
		config.maxLeasesPerPeer = defaultPeerConnectionRegistryMaxLeasesPerPeer
	}
	if config.maxPermits == 0 {
		config.maxPermits = defaultPeerConnectionRegistryMaxPermits
	}
	if config.maxPermitsPerPeer == 0 {
		config.maxPermitsPerPeer = defaultPeerConnectionRegistryMaxPermitsPerPeer
	}
	if config.proxyCapabilityTTL == 0 {
		config.proxyCapabilityTTL = defaultPeerConnectionProxyCapabilityTTL
	}
	if config.dialTimeout == 0 {
		config.dialTimeout = defaultPeerConnectionRegistryDialTimeout
	}
	if config.maxPeers < 1 || config.maxLeases < 1 || config.maxLeasesPerPeer < 1 ||
		config.maxPermits < 1 || config.maxPermitsPerPeer < 1 ||
		config.proxyCapabilityTTL <= 0 || config.dialTimeout <= 0 {
		return nil, errPeerConnectionRegistryInvalid
	}
	closeGate := make(chan struct{}, 1)
	closeGate <- struct{}{}
	return &peerConnectionRegistry{
		resolver:           config.resolver,
		dialer:             config.dialer,
		now:                config.now,
		maxPeers:           config.maxPeers,
		maxLeases:          config.maxLeases,
		maxLeasesPerPeer:   config.maxLeasesPerPeer,
		maxPermits:         config.maxPermits,
		maxPermitsPerPeer:  config.maxPermitsPerPeer,
		proxyCapabilityTTL: config.proxyCapabilityTTL,
		dialTimeout:        config.dialTimeout,
		closeGate:          closeGate,
		peers:              make(map[peer.ID]*peerConnectionRegistryPeer),
		leases:             make(map[string]peer.ID),
		pendingReleases:    make(map[string]peer.ID),
	}, nil
}

func (r *peerConnectionRegistry) acquire(ctx context.Context, request peerConnectionAcquireRequest) (peerConnectionLease, error) {
	if r == nil || ctx == nil || request.requestID == "" || !isPeerConnectionPurpose(request.purpose) {
		return peerConnectionLease{}, errPeerConnectionRegistryInvalid
	}
	if _, err := peer.IDFromBytes([]byte(request.target)); err != nil {
		return peerConnectionLease{}, errPeerConnectionRegistryInvalid
	}
	requestKey := string(request.purpose) + "\x00" + request.requestID
	for {
		if err := ctx.Err(); err != nil {
			return peerConnectionLease{}, err
		}
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return peerConnectionLease{}, errPeerConnectionRegistryClosed
		}
		state := r.peers[request.target]
		if state == nil {
			if len(r.peers) >= r.maxPeers {
				r.mu.Unlock()
				return peerConnectionLease{}, errPeerConnectionRegistryCapacity
			}
			state = &peerConnectionRegistryPeer{
				leases:   make(map[string]peerConnectionLease),
				requests: make(map[string]string),
			}
			r.peers[request.target] = state
		}
		if leaseID := state.requests[requestKey]; leaseID != "" {
			if lease, ok := state.leases[leaseID]; ok {
				r.mu.Unlock()
				return lease, nil
			}
			delete(state.requests, requestKey)
		}
		if state.closing != nil {
			closing := state.closing
			r.mu.Unlock()
			if err := waitForRegistryChannel(ctx, closing); err != nil {
				return peerConnectionLease{}, err
			}
			continue
		}
		if state.pendingReleaseID != "" {
			r.mu.Unlock()
			return peerConnectionLease{}, errPeerConnectionReleasePending
		}
		if state.connected {
			if redialer, ok := state.transport.(peerConnectionRedialableTransport); ok && !redialer.isHealthy() {
				state.connected = false
			} else {
				lease, err := r.issueLeaseLocked(request.target, state, request, requestKey)
				r.mu.Unlock()
				return lease, err
			}
		}
		if state.dialing == nil {
			dialCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.dialTimeout)
			state.dialing = &peerConnectionRegistryDial{done: make(chan struct{}), cancel: cancel}
			go r.runDial(dialCtx, request.target, state, state.dialing)
		}
		dial := state.dialing
		dial.waiters++
		r.mu.Unlock()
		return r.waitForDialAndClaim(ctx, request.target, state, dial, request, requestKey)
	}
}

func (r *peerConnectionRegistry) release(leaseID string) error {
	if r == nil || leaseID == "" {
		return nil
	}
	for {
		r.mu.Lock()
		target, active := r.leases[leaseID]
		if pendingTarget, pending := r.pendingReleases[leaseID]; pending {
			target = pendingTarget
			active = false
		}
		state := r.peers[target]
		if target == "" || state == nil {
			delete(r.leases, leaseID)
			delete(r.pendingReleases, leaseID)
			r.mu.Unlock()
			return nil
		}
		if state.closing != nil {
			closing := state.closing
			r.mu.Unlock()
			<-closing
			continue
		}
		if active {
			requestKey := leaseRequestKey(state, leaseID)
			delete(state.leases, leaseID)
			if requestKey != "" {
				delete(state.requests, requestKey)
			}
			delete(r.leases, leaseID)
			if len(state.leases) > 0 || state.dialing != nil {
				r.mu.Unlock()
				return nil
			}
			state.pendingReleaseID = leaseID
			r.pendingReleases[leaseID] = target
		} else if state.pendingReleaseID != leaseID {
			delete(r.pendingReleases, leaseID)
			r.mu.Unlock()
			return nil
		}
		if state.inFlightPermits > 0 {
			drained := state.permitsDrained
			r.mu.Unlock()
			<-drained
			continue
		}
		transport := state.transport
		if transport == nil {
			delete(r.pendingReleases, leaseID)
			state.pendingReleaseID = ""
			r.mu.Unlock()
			return nil
		}
		state.closing = make(chan struct{})
		closing := state.closing
		r.mu.Unlock()
		return r.finishPeerConnectionRelease(target, state, leaseID, closing, transport)
	}
}

func (r *peerConnectionRegistry) finishPeerConnectionRelease(
	target peer.ID,
	state *peerConnectionRegistryPeer,
	leaseID string,
	closing chan struct{},
	transport peerConnectionTransportLease,
) error {
	releaseErr := transport.release()
	r.mu.Lock()
	if r.peers[target] == state && state.closing == closing {
		state.closing = nil
		if releaseErr == nil {
			delete(r.pendingReleases, leaseID)
			state.pendingReleaseID = ""
			state.transport = nil
			state.connected = false
			if len(state.leases) == 0 && state.dialing == nil {
				delete(r.peers, target)
			}
		}
		close(closing)
	}
	r.mu.Unlock()
	return releaseErr
}

func (r *peerConnectionRegistry) hasLease(leaseID string) bool {
	if r == nil || leaseID == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.leases[leaseID]
	return ok
}

func (r *peerConnectionRegistry) authorizeProxy(
	leaseID string,
	proxyCapability string,
	target peer.ID,
	purpose peerConnectionPurpose,
	streamProtocol string,
) (*peerConnectionProxyPermit, error) {
	if r == nil || leaseID == "" || proxyCapability == "" || target == "" || !isPeerConnectionPurpose(purpose) {
		return nil, errPeerConnectionProxyUnauthorized
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.leases[leaseID] != target {
		return nil, errPeerConnectionProxyUnauthorized
	}
	state := r.peers[target]
	lease, ok := stateLease(state, leaseID)
	if !ok || lease.target != target || lease.purpose != purpose || !lease.proxyExpiresAt.After(r.now()) ||
		!isProxyPurposeProtocolAllowed(purpose, streamProtocol) ||
		len(proxyCapability) != len(lease.proxyCapability) ||
		subtle.ConstantTimeCompare([]byte(lease.proxyCapability), []byte(proxyCapability)) != 1 {
		return nil, errPeerConnectionProxyUnauthorized
	}
	if r.inFlightPermits >= r.maxPermits || state.inFlightPermits >= r.maxPermitsPerPeer {
		return nil, errPeerConnectionRegistryCapacity
	}
	if state.inFlightPermits == 0 {
		state.permitsDrained = make(chan struct{})
	}
	state.inFlightPermits++
	r.inFlightPermits++
	permit := &peerConnectionProxyPermit{
		target: target, purpose: purpose, protocol: streamProtocol,
	}
	permit.release = func() { r.releaseProxyPermit(target, state) }
	return permit, nil
}

func (r *peerConnectionRegistry) releaseProxyPermit(target peer.ID, state *peerConnectionRegistryPeer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.peers[target] != state || state.inFlightPermits == 0 {
		return
	}
	state.inFlightPermits--
	if r.inFlightPermits > 0 {
		r.inFlightPermits--
	}
	if state.inFlightPermits == 0 && state.permitsDrained != nil {
		close(state.permitsDrained)
		state.permitsDrained = nil
	}
}

func (r *peerConnectionRegistry) refreshProxyCapability(leaseID string) (peerConnectionLease, error) {
	if r == nil || leaseID == "" {
		return peerConnectionLease{}, errPeerConnectionProxyUnauthorized
	}
	newCapability, err := newPeerConnectionLeaseID()
	if err != nil {
		return peerConnectionLease{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	target := r.leases[leaseID]
	state := r.peers[target]
	lease, ok := stateLease(state, leaseID)
	if r.closed || target == "" || !ok {
		return peerConnectionLease{}, errPeerConnectionProxyUnauthorized
	}
	now := r.now()
	if lease.proxyExpiresAt.After(now) {
		return lease, nil
	}
	for newCapability == lease.leaseID || newCapability == lease.proxyCapability {
		newCapability, err = newPeerConnectionLeaseID()
		if err != nil {
			return peerConnectionLease{}, err
		}
	}
	lease.proxyCapability = newCapability
	lease.proxyExpiresAt = now.Add(r.proxyCapabilityTTL)
	state.leases[leaseID] = lease
	return lease, nil
}

func stateLease(state *peerConnectionRegistryPeer, leaseID string) (peerConnectionLease, bool) {
	if state == nil || state.closing != nil || state.pendingReleaseID != "" {
		return peerConnectionLease{}, false
	}
	lease, ok := state.leases[leaseID]
	return lease, ok
}

func (r *peerConnectionRegistry) close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		return errPeerConnectionRegistryInvalid
	}
	select {
	case <-r.closeGate:
		defer func() { r.closeGate <- struct{}{} }()
	case <-ctx.Done():
		return ctx.Err()
	}

	r.mu.Lock()
	r.closed = true
	r.leases = make(map[string]peer.ID)
	for _, state := range r.peers {
		state.leases = make(map[string]peerConnectionLease)
		state.requests = make(map[string]string)
		if state.dialing != nil {
			state.dialing.cancel()
		}
	}
	r.mu.Unlock()

	for {
		wait, transport, target, state := r.nextRegistryCloseStep()
		if wait != nil {
			if err := waitForRegistryChannel(ctx, wait); err != nil {
				return err
			}
			continue
		}
		if transport == nil {
			return nil
		}
		releaseErr := transport.release()
		r.mu.Lock()
		if r.peers[target] == state {
			closing := state.closing
			state.closing = nil
			if releaseErr == nil {
				r.clearPendingReleasesForTargetLocked(target, state)
				state.transport = nil
				state.connected = false
				if state.dialing == nil {
					delete(r.peers, target)
				}
			}
			close(closing)
		}
		r.mu.Unlock()
		if releaseErr != nil {
			return releaseErr
		}
	}
}

func (r *peerConnectionRegistry) nextRegistryCloseStep() (
	wait <-chan struct{},
	transport peerConnectionTransportLease,
	target peer.ID,
	state *peerConnectionRegistryPeer,
) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for candidateTarget, candidateState := range r.peers {
		if candidateState.dialing != nil {
			return candidateState.dialing.done, nil, "", nil
		}
		if candidateState.closing != nil {
			return candidateState.closing, nil, "", nil
		}
		if candidateState.inFlightPermits > 0 {
			return candidateState.permitsDrained, nil, "", nil
		}
		if candidateState.transport != nil {
			candidateState.closing = make(chan struct{})
			return nil, candidateState.transport, candidateTarget, candidateState
		}
		r.clearPendingReleasesForTargetLocked(candidateTarget, candidateState)
		delete(r.peers, candidateTarget)
	}
	return nil, nil, "", nil
}

func (r *peerConnectionRegistry) clearPendingReleasesForTargetLocked(
	target peer.ID,
	state *peerConnectionRegistryPeer,
) {
	if state.pendingReleaseID != "" {
		delete(r.pendingReleases, state.pendingReleaseID)
		state.pendingReleaseID = ""
	}
	for leaseID, pendingTarget := range r.pendingReleases {
		if pendingTarget == target {
			delete(r.pendingReleases, leaseID)
		}
	}
}

func (r *peerConnectionRegistry) issueLeaseLocked(target peer.ID, state *peerConnectionRegistryPeer, request peerConnectionAcquireRequest, requestKey string) (peerConnectionLease, error) {
	if len(r.leases) >= r.maxLeases || len(state.leases) >= r.maxLeasesPerPeer {
		return peerConnectionLease{}, errPeerConnectionRegistryCapacity
	}
	leaseID, err := newPeerConnectionLeaseID()
	if err != nil {
		return peerConnectionLease{}, err
	}
	proxyCapability, err := newPeerConnectionLeaseID()
	if err != nil {
		return peerConnectionLease{}, err
	}
	for proxyCapability == leaseID {
		proxyCapability, err = newPeerConnectionLeaseID()
		if err != nil {
			return peerConnectionLease{}, err
		}
	}
	lease := peerConnectionLease{
		leaseID: leaseID, proxyCapability: proxyCapability,
		target: target, purpose: request.purpose, issuedAt: r.now(),
	}
	lease.proxyExpiresAt = lease.issuedAt.Add(r.proxyCapabilityTTL)
	state.leases[leaseID] = lease
	state.requests[requestKey] = leaseID
	r.leases[leaseID] = target
	return lease, nil
}

func (r *peerConnectionRegistry) runDial(ctx context.Context, target peer.ID, state *peerConnectionRegistryPeer, dial *peerConnectionRegistryDial) {
	dialSet, err := r.resolver.resolve(ctx, target)
	if err == nil {
		dialSet, err = activeRegistryDialSet(dialSet, target, r.now())
	}
	r.mu.Lock()
	existingRedialer, isRedial := state.transport.(peerConnectionRedialableTransport)
	r.mu.Unlock()

	var transport peerConnectionTransportLease
	if err == nil {
		if isRedial {
			err = existingRedialer.redial(ctx, cloneRegistryDialSet(dialSet))
			if err == nil {
				transport = existingRedialer
			}
		} else {
			transport, err = r.dialer.connect(ctx, cloneRegistryDialSet(dialSet))
			if err == nil && isNilResolverDependency(transport) {
				err = errPeerConnectionRegistryInvalid
			}
		}
	}
	var abandoned peerConnectionTransportLease
	if err == nil {
		abandoned = transport
	}
	var abandonedClosing chan struct{}
	r.mu.Lock()
	dial.err = err
	if r.peers[target] == state && state.dialing == dial {
		if r.closed {
			dial.err = errPeerConnectionRegistryClosed
		}
		hasOwners := dial.waiters > 0 || len(state.leases) > 0
		state.connected = !r.closed && err == nil && hasOwners
		if state.connected {
			state.transport = transport
			abandoned = nil
		}
		if abandoned != nil {
			// Keep the successful late transport visible as a closing state so
			// Registry Close cannot finish before its protection is released.
			state.connected = true
			state.transport = abandoned
			state.closing = make(chan struct{})
			abandonedClosing = state.closing
		}
	}
	r.mu.Unlock()
	dial.cancel()
	var releaseErr error
	if abandoned != nil {
		releaseErr = abandoned.release()
	}
	r.mu.Lock()
	if r.peers[target] == state && state.dialing == dial {
		if r.closed && !errors.Is(dial.err, errPeerConnectionRegistryClosed) {
			dial.err = errors.Join(errPeerConnectionRegistryClosed, dial.err)
		}
		state.dialing = nil
		if abandonedClosing != nil && state.closing == abandonedClosing {
			state.closing = nil
			if releaseErr == nil {
				state.transport = nil
				state.connected = false
			} else if dial.err == nil || errors.Is(dial.err, errPeerConnectionRegistryClosed) {
				dial.err = errors.Join(dial.err, releaseErr)
			}
			close(abandonedClosing)
		}
		if !state.connected && len(state.leases) == 0 && state.closing == nil {
			delete(r.peers, target)
		}
	} else if releaseErr != nil && dial.err == nil {
		dial.err = releaseErr
	}
	close(dial.done)
	r.mu.Unlock()
}

// The Registry is deliberately agnostic about source priority, but it must not
// flatten a resolver result into peer.AddrInfo: source and expiry are required
// by the Host adapter to keep network-generation eviction enforceable.
func activeRegistryDialSet(dialSet resolvedDialSet, target peer.ID, now time.Time) (resolvedDialSet, error) {
	if dialSet.peerID != target {
		return resolvedDialSet{}, errResolvedPeerRecordPeerMismatch
	}
	current := resolvedDialSet{peerID: target, candidates: make([]resolvedDialCandidate, 0, len(dialSet.candidates))}
	for _, candidate := range dialSet.candidates {
		if candidate.addr == nil || !isPeerResolverSource(candidate.source) {
			return resolvedDialSet{}, errResolvedPeerRecordInvalid
		}
		if !candidate.expiresAt.After(now) {
			continue
		}
		current.candidates = append(current.candidates, candidate)
	}
	if len(current.candidates) == 0 {
		return resolvedDialSet{}, errPeerResolverPeerNotFound
	}
	return current, nil
}

func cloneRegistryDialSet(source resolvedDialSet) resolvedDialSet {
	cloned := resolvedDialSet{peerID: source.peerID, candidates: make([]resolvedDialCandidate, 0, len(source.candidates))}
	for _, candidate := range source.candidates {
		copyAddr, err := multiaddr.NewMultiaddrBytes(candidate.addr.Bytes())
		if err != nil {
			continue
		}
		cloned.candidates = append(cloned.candidates, resolvedDialCandidate{
			addr:      copyAddr,
			source:    candidate.source,
			expiresAt: candidate.expiresAt,
		})
	}
	return cloned
}

func (r *peerConnectionRegistry) waitForDialAndClaim(
	ctx context.Context,
	target peer.ID,
	state *peerConnectionRegistryPeer,
	dial *peerConnectionRegistryDial,
	request peerConnectionAcquireRequest,
	requestKey string,
) (peerConnectionLease, error) {
	select {
	case <-dial.done:
		r.mu.Lock()
		if dial.waiters > 0 {
			dial.waiters--
		}
		if r.peers[target] != state {
			err := dial.err
			r.mu.Unlock()
			if err == nil {
				err = errPeerConnectionRegistryInvalid
			}
			return peerConnectionLease{}, err
		}
		if r.closed {
			transport := r.prepareAbandonedTransportReleaseLocked(target, state, dial)
			r.mu.Unlock()
			return peerConnectionLease{}, r.releaseAbandonedTransport(transport, errPeerConnectionRegistryClosed)
		}
		if dial.err != nil {
			err := dial.err
			r.mu.Unlock()
			return peerConnectionLease{}, err
		}
		if err := ctx.Err(); err != nil {
			transport := r.prepareAbandonedTransportReleaseLocked(target, state, dial)
			r.mu.Unlock()
			return peerConnectionLease{}, r.releaseAbandonedTransport(transport, err)
		}
		if leaseID := state.requests[requestKey]; leaseID != "" {
			if lease, ok := state.leases[leaseID]; ok {
				r.mu.Unlock()
				return lease, nil
			}
			delete(state.requests, requestKey)
		}
		lease, err := r.issueLeaseLocked(target, state, request, requestKey)
		if err != nil {
			transport := r.prepareAbandonedTransportReleaseLocked(target, state, dial)
			r.mu.Unlock()
			return peerConnectionLease{}, r.releaseAbandonedTransport(transport, err)
		}
		r.mu.Unlock()
		return lease, nil
	case <-ctx.Done():
		r.mu.Lock()
		if r.peers[target] == state && dial.waiters > 0 {
			dial.waiters--
			if state.dialing == dial && dial.waiters == 0 && len(state.leases) == 0 {
				dial.cancel()
			}
		}
		transport := r.prepareAbandonedTransportReleaseLocked(target, state, dial)
		r.mu.Unlock()
		return peerConnectionLease{}, r.releaseAbandonedTransport(transport, ctx.Err())
	}
}

type abandonedRegistryTransport struct {
	target    peer.ID
	state     *peerConnectionRegistryPeer
	transport peerConnectionTransportLease
	closing   chan struct{}
}

func (r *peerConnectionRegistry) prepareAbandonedTransportReleaseLocked(
	target peer.ID,
	state *peerConnectionRegistryPeer,
	dial *peerConnectionRegistryDial,
) *abandonedRegistryTransport {
	if r.peers[target] != state || state.dialing != nil || dial.waiters != 0 ||
		!state.connected || state.transport == nil || len(state.leases) != 0 || state.closing != nil {
		return nil
	}
	state.closing = make(chan struct{})
	return &abandonedRegistryTransport{
		target: target, state: state, transport: state.transport, closing: state.closing,
	}
}

func (r *peerConnectionRegistry) releaseAbandonedTransport(
	abandoned *abandonedRegistryTransport,
	cause error,
) error {
	if abandoned == nil || abandoned.transport == nil {
		return cause
	}
	releaseErr := abandoned.transport.release()
	r.mu.Lock()
	if r.peers[abandoned.target] == abandoned.state && abandoned.state.closing == abandoned.closing {
		abandoned.state.closing = nil
		if releaseErr == nil {
			abandoned.state.transport = nil
			abandoned.state.connected = false
			delete(r.peers, abandoned.target)
		}
		close(abandoned.closing)
	}
	r.mu.Unlock()
	return errors.Join(cause, releaseErr)
}

func waitForRegistryChannel(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func isPeerConnectionPurpose(purpose peerConnectionPurpose) bool {
	return purpose == peerConnectionPurposeNAS || purpose == peerConnectionPurposeMailbox ||
		purpose == peerConnectionPurposeApp || purpose == peerConnectionPurposeBootstrap
}

func newPeerConnectionLeaseID() (string, error) {
	var random [24]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(random[:]), nil
}

// request IDs are scoped to active leases. A released request is removed so a
// retry receives a new lease ID; the old lease can never release the new one.
func leaseRequestKey(state *peerConnectionRegistryPeer, leaseID string) string {
	for requestKey, activeLeaseID := range state.requests {
		if activeLeaseID == leaseID {
			return requestKey
		}
	}
	return ""
}
