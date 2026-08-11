package nasapp

import (
	"context"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

type identifyHostRuntimeConfig struct {
	host           host.Host
	hostInstanceID string
	tombstones     peerRecordTombstoneRepository
	now            func() time.Time
	identifyTTL    time.Duration
	sourceTimeout  time.Duration
	dhtFinder      dhtProviderFinder
}

// identifyHostRuntime keeps every Identify resolver component bound to one
// immutable Host lifecycle. It never owns the Host or its connections.
type identifyHostRuntime struct {
	hostInstanceID string
	rounds         *identifyNetworkRoundState
	client         *hostIdentifyFreshSnapshotClient
	source         *identifyResolverSource
	dhtSource      *dhtResolverSource
	resolver       *peerResolver
	registry       *peerConnectionRegistry
	coordinator    *identifyNetworkChangeCoordinator
	closeGate      chan struct{}

	mu            sync.Mutex
	closing       bool
	closed        bool
	adapterClosed bool
	active        int
	drained       chan struct{}
}

func newIdentifyHostRuntime(config identifyHostRuntimeConfig) (*identifyHostRuntime, error) {
	if isNilResolverDependency(config.host) || config.hostInstanceID == "" ||
		isNilResolverDependency(config.tombstones) || config.now == nil || config.identifyTTL <= 0 {
		return nil, errResolvedPeerRecordInvalid
	}
	rounds := newIdentifyNetworkRoundState()
	if _, err := rounds.start(config.hostInstanceID); err != nil {
		return nil, err
	}
	client, err := newHostIdentifyFreshSnapshotClient(
		config.host,
		rounds,
		config.now,
		config.identifyTTL,
	)
	if err != nil {
		_ = rounds.stop(context.Background(), config.hostInstanceID)
		return nil, err
	}
	cleanup := func() {
		_ = rounds.stop(context.Background(), config.hostInstanceID)
		_ = client.Close()
	}
	source, err := newIdentifyResolverSource(client)
	if err != nil {
		cleanup()
		return nil, err
	}
	sources := []peerResolverSource{source}
	var dhtSource *dhtResolverSource
	if !isNilResolverDependency(config.dhtFinder) {
		dhtSource, err = newDHTResolverSource(config.dhtFinder, config.now, privateDHTRecordTTL)
		if err != nil {
			cleanup()
			return nil, err
		}
		sources = append(sources, dhtSource)
	}
	resolver, err := newPeerResolver(peerResolverConfig{
		tombstones:    config.tombstones,
		sources:       sources,
		now:           config.now,
		sourceTimeout: config.sourceTimeout,
	})
	if err != nil {
		cleanup()
		return nil, err
	}
	dialer, err := newHostPeerConnectionDialer(config.host)
	if err != nil {
		cleanup()
		return nil, err
	}
	registry, err := newPeerConnectionRegistry(peerConnectionRegistryConfig{
		resolver: &runtimePeerConnectionResolver{resolver: resolver},
		dialer:   dialer,
		now:      config.now,
	})
	if err != nil {
		cleanup()
		return nil, err
	}
	coordinator, err := newIdentifyNetworkChangeCoordinator(rounds, resolver, config.hostInstanceID)
	if err != nil {
		_ = registry.close(context.Background())
		cleanup()
		return nil, err
	}
	drained := make(chan struct{})
	close(drained)
	closeGate := make(chan struct{}, 1)
	closeGate <- struct{}{}
	return &identifyHostRuntime{
		hostInstanceID: config.hostInstanceID,
		rounds:         rounds,
		client:         client,
		source:         source,
		dhtSource:      dhtSource,
		resolver:       resolver,
		registry:       registry,
		coordinator:    coordinator,
		closeGate:      closeGate,
		drained:        drained,
	}, nil
}

func (r *identifyHostRuntime) resolve(ctx context.Context, target peer.ID) (peerResolution, error) {
	finish, err := r.beginOperation(ctx)
	if err != nil {
		return peerResolution{}, err
	}
	defer finish()
	return r.resolver.resolve(ctx, target)
}

func (r *identifyHostRuntime) acquirePeerConnection(
	ctx context.Context,
	request peerConnectionAcquireRequest,
) (peerConnectionLease, error) {
	finish, err := r.beginOperation(ctx)
	if err != nil {
		return peerConnectionLease{}, err
	}
	defer finish()
	return r.registry.acquire(ctx, request)
}

func (r *identifyHostRuntime) releasePeerConnection(leaseID string) error {
	if r == nil || r.registry == nil {
		return nil
	}
	return r.registry.release(leaseID)
}

func (r *identifyHostRuntime) authorizePeerConnectionProxy(
	ctx context.Context,
	leaseID string,
	proxyCapability string,
	target peer.ID,
	purpose peerConnectionPurpose,
	streamProtocol string,
) (*peerConnectionProxyPermit, error) {
	finish, err := r.beginOperation(ctx)
	if err != nil {
		return nil, errPeerConnectionProxyUnauthorized
	}
	defer finish()
	return r.registry.authorizeProxy(leaseID, proxyCapability, target, purpose, streamProtocol)
}

func (r *identifyHostRuntime) refreshPeerConnectionProxyCapability(leaseID string) (peerConnectionLease, error) {
	finish, err := r.beginOperation(context.Background())
	if err != nil {
		return peerConnectionLease{}, errPeerConnectionProxyUnauthorized
	}
	defer finish()
	return r.registry.refreshProxyCapability(leaseID)
}

func (r *identifyHostRuntime) networkChange(
	ctx context.Context,
	refresh func(context.Context) error,
) error {
	finish, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer finish()
	return r.coordinator.run(ctx, identifyRefreshModeNetworkChange, refresh)
}

func (r *identifyHostRuntime) currentRound() identifyObservationRound {
	if r == nil || r.rounds == nil {
		return identifyObservationRound{}
	}
	return r.rounds.current()
}

func (r *identifyHostRuntime) isActive() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.closing && !r.closed && r.registry != nil
}

func (r *identifyHostRuntime) close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		return errIdentifyNetworkRoundUnavailable
	}
	select {
	case <-r.closeGate:
		defer func() { r.closeGate <- struct{}{} }()
	case <-ctx.Done():
		return ctx.Err()
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closing = true
	registry := r.registry
	r.mu.Unlock()
	if registry == nil {
		return errPeerConnectionRegistryInvalid
	}

	if err := r.coordinator.stop(ctx); err != nil {
		return err
	}
	if err := registry.close(ctx); err != nil {
		return err
	}
	r.mu.Lock()
	adapterClosed := r.adapterClosed
	r.mu.Unlock()
	if !adapterClosed {
		if err := r.client.CloseContext(ctx); err != nil {
			return err
		}
		r.mu.Lock()
		r.adapterClosed = true
		r.mu.Unlock()
	}

	r.mu.Lock()
	drained := r.drained
	r.mu.Unlock()
	select {
	case <-drained:
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type runtimePeerConnectionResolver struct {
	resolver *peerResolver
}

func (r *runtimePeerConnectionResolver) resolve(ctx context.Context, target peer.ID) (resolvedDialSet, error) {
	if r == nil || isNilResolverDependency(r.resolver) {
		return resolvedDialSet{}, errPeerConnectionRegistryInvalid
	}
	resolution, err := r.resolver.resolve(ctx, target)
	if err != nil {
		return resolvedDialSet{}, err
	}
	return resolution.dialSet, nil
}

func (r *identifyHostRuntime) beginOperation(ctx context.Context) (func(), error) {
	if r == nil || ctx == nil {
		return nil, errIdentifyNetworkRoundUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing || r.closed {
		return nil, errIdentifyNetworkRoundUnavailable
	}
	if r.active == 0 {
		r.drained = make(chan struct{})
	}
	r.active++
	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			r.active--
			if r.active == 0 {
				close(r.drained)
			}
			r.mu.Unlock()
		})
	}, nil
}
