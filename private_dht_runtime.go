package nasapp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ipfs/go-cid"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	eventbus "github.com/libp2p/go-libp2p/p2p/host/eventbus"
	ma "github.com/multiformats/go-multiaddr"
	mh "github.com/multiformats/go-multihash"
)

const (
	privateDHTProtocolPrefix     protocol.ID = "/wxb"
	privateDHTProviderNamespace              = "wxb-peer-connectivity-v1"
	privateDHTDialTimeout                    = 5 * time.Second
	privateDHTRetryMin                       = 5 * time.Second
	privateDHTRetryMax                       = time.Minute
	privateDHTRepublishInterval              = 30 * time.Minute
	privateDHTEventDebounce                  = 500 * time.Millisecond
	privateDHTRecordTTL                      = time.Minute
	privateDHTMaxBootstrapPeers              = 16
	privateDHTMaxSingleAddrBytes             = 2 * 1024
)

type privateDHTClientRuntime struct {
	host               host.Host
	hostPeerID         peer.ID
	hostInstanceID     string
	fingerprint        string
	dht                *dht.IpfsDHT
	bootstrapPeers     []peer.AddrInfo
	ctx                context.Context
	cancel             context.CancelFunc
	ready              chan struct{}
	published          chan struct{}
	done               chan struct{}
	eventDone          chan struct{}
	readyOnce          sync.Once
	publishedOnce      sync.Once
	events             event.Subscription
	maintenanceWake    chan struct{}
	eventWake          chan struct{}
	closeMu            sync.Mutex
	closeGate          chan struct{}
	closing            bool
	closed             bool
	active             int
	drained            chan struct{}
	healthy            bool
	publishCount       uint64
	closeOnce          sync.Once
	closeDone          chan struct{}
	closeErr           error
	closeErrReported   bool
	closeDHT           func() error
	closeWorkerStarted bool
	publishProvider    func(context.Context) error
	knownRoutingPeers  map[peer.ID]struct{}
}

func newPrivateDHTClientRuntime(
	ctx context.Context,
	h host.Host,
	bootstrapPeers []peer.AddrInfo,
	hostInstanceID string,
	fingerprint string,
) (*privateDHTClientRuntime, error) {
	if ctx == nil || h == nil || hostInstanceID == "" || fingerprint == "" {
		return nil, fmt.Errorf("private DHT client dependency unavailable")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	peers, err := normalizePrivateDHTBootstrapPeers(h.ID(), bootstrapPeers)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	instance, err := dht.New(
		runCtx,
		h,
		dht.ProtocolPrefix(privateDHTProtocolPrefix),
		dht.Mode(dht.ModeClient),
		dht.BootstrapPeers(peers...),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("create private DHT client: %w", err)
	}
	events, err := h.EventBus().Subscribe([]any{
		new(event.EvtLocalAddressesUpdated),
		new(event.EvtPeerConnectednessChanged),
	}, eventbus.Name("private-dht-maintenance"), eventbus.BufSize(32))
	if err != nil {
		cancel()
		_ = instance.Close()
		return nil, fmt.Errorf("subscribe private DHT maintenance events: %w", err)
	}
	drained := make(chan struct{})
	close(drained)
	closeGate := make(chan struct{}, 1)
	closeGate <- struct{}{}
	runtime := &privateDHTClientRuntime{
		host:              h,
		hostPeerID:        h.ID(),
		hostInstanceID:    hostInstanceID,
		fingerprint:       fingerprint,
		dht:               instance,
		bootstrapPeers:    peers,
		ctx:               runCtx,
		cancel:            cancel,
		ready:             make(chan struct{}),
		published:         make(chan struct{}),
		done:              make(chan struct{}),
		eventDone:         make(chan struct{}),
		events:            events,
		maintenanceWake:   make(chan struct{}, 1),
		eventWake:         make(chan struct{}, 1),
		closeGate:         closeGate,
		drained:           drained,
		closeDone:         make(chan struct{}),
		closeDHT:          instance.Close,
		knownRoutingPeers: make(map[peer.ID]struct{}),
	}
	runtime.publishProvider = runtime.publishSelf
	go runtime.runEventPump()
	go runtime.runBootstrap()
	return runtime, nil
}

func (r *privateDHTClientRuntime) waitReady(ctx context.Context) error {
	if r == nil || ctx == nil {
		return errPeerResolverSourceUnavailable
	}
	select {
	case <-r.ready:
		return nil
	case <-r.done:
		select {
		case <-r.ready:
			return nil
		default:
			return errPeerResolverSourceUnavailable
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *privateDHTClientRuntime) waitPublished(ctx context.Context) error {
	if r == nil || ctx == nil {
		return errPeerResolverSourceUnavailable
	}
	r.closeMu.Lock()
	closing := r.closing || r.closed
	r.closeMu.Unlock()
	if closing {
		return errPeerResolverSourceUnavailable
	}
	select {
	case <-r.published:
		return nil
	case <-r.done:
		select {
		case <-r.published:
			return nil
		default:
			return errPeerResolverSourceUnavailable
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *privateDHTClientRuntime) isActive() bool {
	if r == nil {
		return false
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	return !r.closing && !r.closed
}

func (r *privateDHTClientRuntime) matches(
	h host.Host,
	hostInstanceID string,
	fingerprint string,
) bool {
	if r == nil || h == nil {
		return false
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	return !r.closing && !r.closed &&
		r.host == h && r.hostPeerID == h.ID() &&
		r.hostInstanceID == hostInstanceID && r.fingerprint == fingerprint
}

func (r *privateDHTClientRuntime) isHealthyNow() bool {
	if r == nil {
		return false
	}
	r.closeMu.Lock()
	healthy := !r.closing && !r.closed && r.healthy
	r.closeMu.Unlock()
	if !healthy {
		return false
	}
	return r.hasConnectedRoutingPeer()
}

func (r *privateDHTClientRuntime) hasConnectedRoutingPeer() bool {
	connected := false
	for _, candidate := range r.dht.RoutingTable().ListPeers() {
		r.closeMu.Lock()
		r.knownRoutingPeers[candidate] = struct{}{}
		r.closeMu.Unlock()
		if r.host.Network().Connectedness(candidate) == network.Connected {
			connected = true
		}
	}
	return connected
}

func (r *privateDHTClientRuntime) publicationCount() uint64 {
	if r == nil {
		return 0
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	return r.publishCount
}

func (r *privateDHTClientRuntime) findProviders(ctx context.Context, target peer.ID) (dhtProviderBatch, error) {
	if r == nil || ctx == nil {
		return dhtProviderBatch{}, errPeerResolverSourceUnavailable
	}
	operationCtx, instance, finish, err := r.beginOperation(ctx)
	if err != nil {
		return dhtProviderBatch{}, err
	}
	defer finish()
	if err := r.waitReady(operationCtx); err != nil {
		return dhtProviderBatch{}, err
	}
	if !r.isHealthyNow() {
		r.signalMaintenance()
		return dhtProviderBatch{}, errPeerResolverSourceUnavailable
	}
	key, err := privateDHTProviderKey(target)
	if err != nil {
		return dhtProviderBatch{}, errors.Join(errPeerResolverSourceInvalid, err)
	}
	queryCtx, cancel := context.WithCancel(operationCtx)
	defer cancel()
	results := instance.FindProvidersAsync(queryCtx, key, maxDHTProviderResults+1)
	return collectPrivateDHTProviderBatch(queryCtx, target, results)
}

func (r *privateDHTClientRuntime) publishSelf(ctx context.Context) error {
	operationCtx, instance, finish, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer finish()
	key, err := privateDHTProviderKey(r.host.ID())
	if err != nil {
		return errors.Join(errPeerResolverSourceInvalid, err)
	}
	if err := instance.Provide(operationCtx, key, true); err != nil {
		return fmt.Errorf("publish private DHT provider: %w", err)
	}
	r.closeMu.Lock()
	r.publishCount++
	r.closeMu.Unlock()
	return nil
}

func (r *privateDHTClientRuntime) close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		return errPeerResolverSourceUnavailable
	}
	select {
	case <-r.closeGate:
		defer func() { r.closeGate <- struct{}{} }()
	case <-ctx.Done():
		return ctx.Err()
	}
	r.closeMu.Lock()
	if r.closed {
		err := error(nil)
		if r.closeErr != nil && !r.closeErrReported {
			err = r.closeErr
			r.closeErrReported = true
		}
		r.closeMu.Unlock()
		return err
	}
	r.closing = true
	r.cancel()
	drained := r.drained
	r.closeMu.Unlock()
	select {
	case <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-r.eventDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-drained:
	case <-ctx.Done():
		return ctx.Err()
	}
	r.closeOnce.Do(func() {
		r.closeMu.Lock()
		r.closeWorkerStarted = true
		r.closeMu.Unlock()
		go func() {
			err := r.closeDHT()
			r.closeMu.Lock()
			r.closed = true
			if err != nil {
				r.closeErr = fmt.Errorf("close private DHT client: %w", err)
			}
			r.closeMu.Unlock()
			close(r.closeDone)
		}()
	})
	select {
	case <-r.closeDone:
		r.closeMu.Lock()
		err := r.closeErr
		if err != nil {
			r.closeErrReported = true
		}
		r.closeMu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *privateDHTClientRuntime) beginOperation(ctx context.Context) (context.Context, *dht.IpfsDHT, func(), error) {
	if r == nil || ctx == nil {
		return nil, nil, nil, errPeerResolverSourceUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	r.closeMu.Lock()
	if r.closing || r.closed {
		r.closeMu.Unlock()
		return nil, nil, nil, errPeerResolverSourceUnavailable
	}
	if r.active == 0 {
		r.drained = make(chan struct{})
	}
	r.active++
	instance := r.dht
	runtimeCtx := r.ctx
	r.closeMu.Unlock()

	operationCtx, cancel := context.WithCancel(ctx)
	stopRuntimeCancel := context.AfterFunc(runtimeCtx, cancel)
	var once sync.Once
	finish := func() {
		once.Do(func() {
			stopRuntimeCancel()
			cancel()
			r.closeMu.Lock()
			r.active--
			if r.active == 0 {
				close(r.drained)
			}
			r.closeMu.Unlock()
		})
	}
	return operationCtx, instance, finish, nil
}

func collectPrivateDHTProviderBatch(
	ctx context.Context,
	target peer.ID,
	results <-chan peer.AddrInfo,
) (dhtProviderBatch, error) {
	providers := make([]peer.AddrInfo, 0)
	addressCount := 0
	addressBytes := 0
	for result := range results {
		if len(providers) >= maxDHTProviderResults {
			return dhtProviderBatch{}, fmt.Errorf("%w: private DHT provider batch too large", errPeerResolverSourceInvalid)
		}
		if result.ID != target {
			return dhtProviderBatch{}, fmt.Errorf("%w: private DHT provider peer mismatch", errPeerResolverSourceInvalid)
		}
		addressCount += len(result.Addrs)
		if addressCount > maxResolvedPeerRecordRawAddresses {
			return dhtProviderBatch{}, fmt.Errorf("%w: private DHT address batch too large", errPeerResolverSourceInvalid)
		}
		for _, address := range result.Addrs {
			if len(address) == 0 || len(address.Bytes()) > privateDHTMaxSingleAddrBytes {
				return dhtProviderBatch{}, fmt.Errorf("%w: private DHT address has invalid size", errPeerResolverSourceInvalid)
			}
			addressBytes += len(address.Bytes())
			if addressBytes > maxResolvedPeerRecordAddressBytes {
				return dhtProviderBatch{}, fmt.Errorf("%w: private DHT address bytes too large", errPeerResolverSourceInvalid)
			}
		}
		providers = append(providers, clonePrivateDHTAddrInfo(result))
	}
	if err := ctx.Err(); err != nil {
		return dhtProviderBatch{}, err
	}
	if len(providers) == 0 {
		return dhtProviderBatch{}, errPeerResolverSourceNotFound
	}
	return dhtProviderBatch{providers: providers, complete: true}, nil
}

func (r *privateDHTClientRuntime) runBootstrap() {
	defer func() {
		r.closeMu.Lock()
		r.healthy = false
		r.closeMu.Unlock()
		_ = r.events.Close()
		close(r.done)
	}()
	delay := privateDHTRetryMin
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			var bootstrapErr error
			if !r.hasConnectedRoutingPeer() {
				bootstrapErr = r.bootstrapOnce()
			}
			currentlyHealthy := bootstrapErr == nil && r.hasConnectedRoutingPeer()
			r.closeMu.Lock()
			r.healthy = currentlyHealthy && !r.closing && !r.closed
			r.closeMu.Unlock()
			if currentlyHealthy {
				r.readyOnce.Do(func() { close(r.ready) })
			}
			publishErr := bootstrapErr
			if currentlyHealthy {
				publishErr = r.runPublishProvider(r.ctx)
				if publishErr == nil {
					r.publishedOnce.Do(func() { close(r.published) })
				}
			}
			nextDelay := delay
			if bootstrapErr == nil && publishErr == nil {
				nextDelay = privateDHTRepublishInterval
				delay = privateDHTRetryMin
			} else {
				delay *= 2
				if delay > privateDHTRetryMax {
					delay = privateDHTRetryMax
				}
			}
			resetPrivateDHTTimer(timer, nextDelay)
		case <-r.maintenanceWake:
			resetPrivateDHTTimer(timer, 0)
		case <-r.eventWake:
			resetPrivateDHTTimer(timer, privateDHTEventDebounce)
		case <-r.ctx.Done():
			return
		}
	}
}

func (r *privateDHTClientRuntime) runEventPump() {
	defer close(r.eventDone)
	events := r.events.Out()
	for {
		select {
		case raw, ok := <-events:
			if !ok {
				return
			}
			if r.isMaintenanceEvent(raw) {
				r.signalEventMaintenance()
			}
		case <-r.ctx.Done():
			return
		}
	}
}

func (r *privateDHTClientRuntime) signalEventMaintenance() {
	select {
	case r.eventWake <- struct{}{}:
	default:
	}
}

func (r *privateDHTClientRuntime) runPublishProvider(ctx context.Context) error {
	r.closeMu.Lock()
	publish := r.publishProvider
	r.closeMu.Unlock()
	return publish(ctx)
}

func (r *privateDHTClientRuntime) signalMaintenance() {
	if r == nil {
		return
	}
	select {
	case r.maintenanceWake <- struct{}{}:
	default:
	}
}

func (r *privateDHTClientRuntime) isMaintenanceEvent(raw any) bool {
	switch update := raw.(type) {
	case event.EvtLocalAddressesUpdated:
		return true
	case event.EvtPeerConnectednessChanged:
		for _, candidate := range r.bootstrapPeers {
			if candidate.ID == update.Peer {
				return true
			}
		}
		if r.dht.RoutingTable().Find(update.Peer) == update.Peer {
			r.closeMu.Lock()
			r.knownRoutingPeers[update.Peer] = struct{}{}
			r.closeMu.Unlock()
			return true
		}
		r.closeMu.Lock()
		_, known := r.knownRoutingPeers[update.Peer]
		if known && update.Connectedness != network.Connected {
			delete(r.knownRoutingPeers, update.Peer)
		}
		r.closeMu.Unlock()
		return known
	}
	return false
}

func resetPrivateDHTTimer(timer *time.Timer, delay time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(delay)
}

func (r *privateDHTClientRuntime) bootstrapOnce() error {
	roundCtx, roundCancel := context.WithCancel(r.ctx)
	var workers sync.WaitGroup
	defer func() {
		roundCancel()
		workers.Wait()
	}()
	type dialResult struct {
		peerID peer.ID
		err    error
	}
	results := make(chan dialResult, len(r.bootstrapPeers))
	for _, candidate := range r.bootstrapPeers {
		candidate := candidate
		workers.Add(1)
		go func() {
			defer workers.Done()
			dialCtx, cancel := context.WithTimeout(roundCtx, privateDHTDialTimeout)
			defer cancel()
			results <- dialResult{peerID: candidate.ID, err: r.host.Connect(dialCtx, candidate)}
		}()
	}
	candidates := make([]peer.ID, 0, len(r.bootstrapPeers))
	for _, candidate := range r.bootstrapPeers {
		candidates = append(candidates, candidate.ID)
	}
	readyCtx, cancel := context.WithTimeout(r.ctx, privateDHTDialTimeout)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	remaining := len(r.bootstrapPeers)
	dialFailures := 0
	bootstrapFailures := 0
	for {
		if r.hasConnectedConfiguredRoutingPeer(candidates) {
			return nil
		}
		select {
		case result := <-results:
			remaining--
			if result.err != nil {
				dialFailures++
				if remaining == 0 && dialFailures == len(r.bootstrapPeers) {
					return fmt.Errorf("all private DHT bootstraps unavailable: dial_failures=%d", dialFailures)
				}
				continue
			}
			if err := r.dht.Bootstrap(readyCtx); err != nil {
				bootstrapFailures++
			}
		case <-ticker.C:
		case <-readyCtx.Done():
			return fmt.Errorf("private DHT routing table has no healthy configured bootstrap: dial_failures=%d bootstrap_failures=%d: %w", dialFailures, bootstrapFailures, readyCtx.Err())
		}
	}
}

func (r *privateDHTClientRuntime) hasConnectedConfiguredRoutingPeer(candidates []peer.ID) bool {
	for _, candidate := range candidates {
		if r.dht.RoutingTable().Find(candidate) == candidate &&
			r.host.Network().Connectedness(candidate) == network.Connected {
			return true
		}
	}
	return false
}

func privateDHTProviderKey(target peer.ID) (cid.Cid, error) {
	if target == "" {
		return cid.Undef, fmt.Errorf("target peer ID is empty")
	}
	if _, err := peer.IDFromBytes([]byte(target)); err != nil {
		return cid.Undef, fmt.Errorf("invalid target peer ID: %w", err)
	}
	payload := make([]byte, 0, len(privateDHTProviderNamespace)+1+len(target))
	payload = append(payload, privateDHTProviderNamespace...)
	payload = append(payload, 0)
	payload = append(payload, []byte(target)...)
	digest, err := mh.Sum(payload, mh.SHA2_256, -1)
	if err != nil {
		return cid.Undef, fmt.Errorf("hash private DHT provider key: %w", err)
	}
	return cid.NewCidV1(cid.Raw, digest), nil
}

func normalizePrivateDHTBootstrapPeers(local peer.ID, peers []peer.AddrInfo) ([]peer.AddrInfo, error) {
	if len(peers) == 0 || len(peers) > privateDHTMaxBootstrapPeers {
		return nil, fmt.Errorf("private DHT bootstrap pool must contain 1..%d peers", privateDHTMaxBootstrapPeers)
	}
	result := make([]peer.AddrInfo, len(peers))
	seen := make(map[peer.ID]struct{}, len(peers))
	for i, candidate := range peers {
		if candidate.ID == "" || len(candidate.Addrs) == 0 {
			return nil, fmt.Errorf("private DHT bootstrap %d has no peer ID or address", i)
		}
		if candidate.ID == local {
			return nil, fmt.Errorf("private DHT bootstrap %d points to the local Host", i)
		}
		for j, address := range candidate.Addrs {
			if _, err := address.ValueForProtocol(ma.P_CIRCUIT); err == nil {
				return nil, fmt.Errorf("private DHT bootstrap %d address %d uses p2p-circuit", i, j)
			}
		}
		if _, exists := seen[candidate.ID]; exists {
			return nil, fmt.Errorf("private DHT bootstrap peer %s is duplicated", candidate.ID)
		}
		seen[candidate.ID] = struct{}{}
		result[i] = clonePrivateDHTAddrInfo(candidate)
	}
	return result, nil
}

func clonePrivateDHTAddrInfo(info peer.AddrInfo) peer.AddrInfo {
	cloned := peer.AddrInfo{ID: info.ID, Addrs: make([]ma.Multiaddr, len(info.Addrs))}
	for i, address := range info.Addrs {
		cloned.Addrs[i] = append(ma.Multiaddr(nil), address...)
	}
	return cloned
}
