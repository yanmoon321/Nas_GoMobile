package nasapp

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

var (
	errPeerConnectionRegistryInvalid  = errors.New("peer connection registry request is invalid")
	errPeerConnectionRegistryCapacity = errors.New("peer connection registry capacity reached")
	errPeerConnectionRegistryClosed   = errors.New("peer connection registry is closed")
)

const (
	defaultPeerConnectionRegistryMaxPeers    = 64
	defaultPeerConnectionRegistryDialTimeout = 10 * time.Second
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

// peerConnectionLease is opaque to callers. leaseID is intentionally unique
// for each active acquire lifetime and is the only accepted release key.
type peerConnectionLease struct {
	leaseID  string
	target   peer.ID
	purpose  peerConnectionPurpose
	issuedAt time.Time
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

type peerConnectionRegistryConfig struct {
	resolver    peerConnectionResolver
	dialer      peerConnectionDialer
	now         func() time.Time
	maxPeers    int
	dialTimeout time.Duration
}

// peerConnectionRegistry is Host-owned by construction through its dialer.
// It never owns Host lifecycle and emits no v1 transport/UI events.
type peerConnectionRegistry struct {
	resolver    peerConnectionResolver
	dialer      peerConnectionDialer
	now         func() time.Time
	maxPeers    int
	dialTimeout time.Duration

	mu     sync.Mutex
	closed bool
	peers  map[peer.ID]*peerConnectionRegistryPeer
	leases map[string]peer.ID
}

type peerConnectionRegistryPeer struct {
	connected bool
	dialing   *peerConnectionRegistryDial
	closing   chan struct{}
	transport peerConnectionTransportLease
	leases    map[string]peerConnectionLease
	requests  map[string]string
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
	if config.dialTimeout == 0 {
		config.dialTimeout = defaultPeerConnectionRegistryDialTimeout
	}
	if config.maxPeers < 1 || config.dialTimeout <= 0 {
		return nil, errPeerConnectionRegistryInvalid
	}
	return &peerConnectionRegistry{
		resolver:    config.resolver,
		dialer:      config.dialer,
		now:         config.now,
		maxPeers:    config.maxPeers,
		dialTimeout: config.dialTimeout,
		peers:       make(map[peer.ID]*peerConnectionRegistryPeer),
		leases:      make(map[string]peer.ID),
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
		if state.connected {
			lease, err := r.issueLeaseLocked(request.target, state, request, requestKey)
			r.mu.Unlock()
			return lease, err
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
	r.mu.Lock()
	target, ok := r.leases[leaseID]
	if !ok {
		r.mu.Unlock()
		return nil
	}
	state := r.peers[target]
	if state == nil {
		delete(r.leases, leaseID)
		r.mu.Unlock()
		return nil
	}
	requestKey := leaseRequestKey(state, leaseID)
	delete(state.leases, leaseID)
	if requestKey != "" {
		delete(state.requests, requestKey)
	}
	delete(r.leases, leaseID)
	if len(state.leases) > 0 || state.dialing != nil || state.closing != nil {
		r.mu.Unlock()
		return nil
	}
	state.closing = make(chan struct{})
	closing := state.closing
	transport := state.transport
	state.transport = nil
	r.mu.Unlock()

	closeErr := transport.release()
	r.mu.Lock()
	if r.peers[target] == state {
		state.connected = false
		state.closing = nil
		if len(state.leases) == 0 && state.dialing == nil {
			delete(r.peers, target)
		}
	}
	close(closing)
	r.mu.Unlock()
	return closeErr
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

func (r *peerConnectionRegistry) issueLeaseLocked(target peer.ID, state *peerConnectionRegistryPeer, request peerConnectionAcquireRequest, requestKey string) (peerConnectionLease, error) {
	leaseID, err := newPeerConnectionLeaseID()
	if err != nil {
		return peerConnectionLease{}, err
	}
	lease := peerConnectionLease{leaseID: leaseID, target: target, purpose: request.purpose, issuedAt: r.now().UTC()}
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
	var transport peerConnectionTransportLease
	if err == nil {
		transport, err = r.dialer.connect(ctx, cloneRegistryDialSet(dialSet))
		if err == nil && isNilResolverDependency(transport) {
			err = errPeerConnectionRegistryInvalid
		}
	}
	var abandoned peerConnectionTransportLease
	if err == nil {
		abandoned = transport
	}
	r.mu.Lock()
	dial.err = err
	if r.peers[target] == state && state.dialing == dial {
		state.dialing = nil
		state.connected = err == nil && dial.waiters > 0
		if state.connected {
			state.transport = transport
			abandoned = nil
		}
		if !state.connected && len(state.leases) == 0 && state.closing == nil {
			delete(r.peers, target)
		}
	}
	close(dial.done)
	r.mu.Unlock()
	dial.cancel()
	if abandoned != nil {
		_ = abandoned.release()
	}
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
		if dial.err != nil {
			err := dial.err
			r.mu.Unlock()
			return peerConnectionLease{}, err
		}
		if err := ctx.Err(); err != nil {
			transport := r.detachUnclaimedTransportLocked(target, state, dial)
			r.mu.Unlock()
			return peerConnectionLease{}, releaseAbandonedRegistryTransport(transport, err)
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
			transport := r.detachUnclaimedTransportLocked(target, state, dial)
			r.mu.Unlock()
			return peerConnectionLease{}, releaseAbandonedRegistryTransport(transport, err)
		}
		r.mu.Unlock()
		return lease, nil
	case <-ctx.Done():
		r.mu.Lock()
		if r.peers[target] == state && dial.waiters > 0 {
			dial.waiters--
			if state.dialing == dial && dial.waiters == 0 {
				dial.cancel()
			}
		}
		transport := r.detachUnclaimedTransportLocked(target, state, dial)
		r.mu.Unlock()
		return peerConnectionLease{}, releaseAbandonedRegistryTransport(transport, ctx.Err())
	}
}

func (r *peerConnectionRegistry) detachUnclaimedTransportLocked(
	target peer.ID,
	state *peerConnectionRegistryPeer,
	dial *peerConnectionRegistryDial,
) peerConnectionTransportLease {
	if r.peers[target] != state || state.dialing != nil || dial.waiters != 0 ||
		!state.connected || len(state.leases) != 0 || state.closing != nil {
		return nil
	}
	transport := state.transport
	state.transport = nil
	state.connected = false
	delete(r.peers, target)
	return transport
}

func releaseAbandonedRegistryTransport(transport peerConnectionTransportLease, cause error) error {
	if transport == nil {
		return cause
	}
	return errors.Join(cause, transport.release())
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
