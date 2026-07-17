package nasapp

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	ma "github.com/multiformats/go-multiaddr"
)

type hostIDServiceProvider interface {
	IDService() identify.IDService
}

type hostIdentifyConnectionSlot struct {
	state   *identifyConnectionState
	conn    network.Conn
	binding peerIdentityConnection
	round   identifyObservationRound
}

// hostIdentifyFreshSnapshotClient adapts one long-lived libp2p Host to the
// resolver's scoped Identify source. It observes existing connections only.
type hostIdentifyFreshSnapshotClient struct {
	host           host.Host
	hostInstanceID string
	freshService   identify.FreshIDService
	rounds         *identifyNetworkRoundState
	now            func() time.Time
	ttl            time.Duration
	notifiee       *network.NotifyBundle
	lifecycleCtx   context.Context
	cancel         context.CancelFunc
	active         sync.WaitGroup
	closeDone      chan struct{}
	closeWaitOnce  sync.Once

	mu     sync.Mutex
	closed bool
	slots  map[peer.ID]*hostIdentifyConnectionSlot
}

func newHostIdentifyFreshSnapshotClient(
	h host.Host,
	rounds *identifyNetworkRoundState,
	now func() time.Time,
	ttl time.Duration,
) (*hostIdentifyFreshSnapshotClient, error) {
	if isNilResolverDependency(h) || rounds == nil || now == nil || ttl <= 0 ||
		ttl > defaultPeerRecordPolicy().maxObservationTTL[peerAddressSourceIdentify] {
		return nil, errResolvedPeerRecordInvalid
	}
	initialRound := rounds.current()
	if initialRound.hostInstanceID == "" || initialRound.networkRound == 0 {
		return nil, errPeerResolverSourceUnavailable
	}
	provider, ok := h.(hostIDServiceProvider)
	if !ok {
		return nil, errPeerResolverSourceUnavailable
	}
	idService := provider.IDService()
	freshService, ok := idService.(identify.FreshIDService)
	if !ok || isNilResolverDependency(freshService) {
		return nil, errPeerResolverSourceUnavailable
	}

	lifecycleCtx, cancel := context.WithCancel(context.Background())
	client := &hostIdentifyFreshSnapshotClient{
		host:           h,
		hostInstanceID: initialRound.hostInstanceID,
		freshService:   freshService,
		rounds:         rounds,
		now:            now,
		ttl:            ttl,
		lifecycleCtx:   lifecycleCtx,
		cancel:         cancel,
		closeDone:      make(chan struct{}),
		slots:          make(map[peer.ID]*hostIdentifyConnectionSlot),
	}
	client.notifiee = &network.NotifyBundle{DisconnectedF: func(_ network.Network, conn network.Conn) {
		client.retireConnection(conn)
	}}
	h.Network().Notify(client.notifiee)
	return client, nil
}

func (c *hostIdentifyFreshSnapshotClient) currentRound() identifyObservationRound {
	if c == nil || c.rounds == nil {
		return identifyObservationRound{}
	}
	round := c.rounds.current()
	if round.hostInstanceID != c.hostInstanceID {
		return identifyObservationRound{}
	}
	return round
}

func (c *hostIdentifyFreshSnapshotClient) fresh(
	ctx context.Context,
	target peer.ID,
	round identifyObservationRound,
) (identifyPeerSnapshot, error) {
	if c == nil || ctx == nil || round.hostInstanceID == "" || round.networkRound == 0 {
		return identifyPeerSnapshot{}, errPeerResolverSourceUnavailable
	}
	if err := ctx.Err(); err != nil {
		return identifyPeerSnapshot{}, err
	}
	operationCtx, finishOperation, err := c.beginFreshOperation(ctx)
	if err != nil {
		return identifyPeerSnapshot{}, err
	}
	defer finishOperation()
	ctx = operationCtx
	if _, err := peer.IDFromBytes([]byte(target)); err != nil || c.currentRound() != round {
		return identifyPeerSnapshot{}, errPeerResolverSourceUnavailable
	}

	connections := c.connectionCandidates(target)
	if len(connections) == 0 {
		return identifyPeerSnapshot{}, errPeerResolverSourceUnavailable
	}
	var lastErr error
	for _, conn := range connections {
		fresh, err := c.freshService.IdentifyConnFresh(ctx, conn)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return identifyPeerSnapshot{}, ctxErr
			}
			lastErr = err
			continue
		}
		if fresh.PeerID != target || fresh.PeerID != conn.RemotePeer() || fresh.ConnectionID == "" ||
			fresh.ConnectionID != conn.ID() || conn.LocalPeer() != c.host.ID() {
			return identifyPeerSnapshot{}, errPeerResolverSourceInvalid
		}
		binding := peerIdentityConnection{target: target, connectionID: fresh.ConnectionID}
		if err := c.rounds.withCurrent(ctx, round, func() error {
			return c.bindConnection(conn, binding, round)
		}); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return identifyPeerSnapshot{}, err
			}
			lastErr = err
			continue
		}
		observedAt := c.now()
		return identifyPeerSnapshot{
			peerID:         target,
			addrs:          cloneIdentifyMultiaddrs(fresh.ListenAddrs),
			hostInstanceID: round.hostInstanceID,
			networkRound:   round.networkRound,
			connectionID:   fresh.ConnectionID,
			authenticated:  true,
			observedAt:     observedAt,
			expiresAt:      observedAt.Add(c.ttl),
		}, nil
	}
	if lastErr == nil {
		lastErr = errPeerResolverSourceUnavailable
	}
	return identifyPeerSnapshot{}, errors.Join(errPeerResolverSourceUnavailable, lastErr)
}

func (c *hostIdentifyFreshSnapshotClient) commitScope(
	target peer.ID,
	connectionID string,
	round identifyObservationRound,
) (identifyCommitScope, error) {
	if c == nil || !validPeerIdentityConnection(peerIdentityConnection{target: target, connectionID: connectionID}) {
		return identifyCommitScope{}, errResolvedPeerRecordInvalid
	}
	expected := peerIdentityConnection{target: target, connectionID: connectionID}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return identifyCommitScope{}, errPeerResolverSourceUnavailable
	}
	slot := c.slots[target]
	if slot == nil || slot.binding != expected || slot.round != round || slot.conn == nil || slot.conn.IsClosed() {
		return identifyCommitScope{}, errPeerResolverSourceUnavailable
	}
	var scope identifyCommitScope
	err := slot.state.withCurrent(expected, func() error {
		var createErr error
		scope, createErr = newIdentifyCommitScope(c.rounds, round, slot.state, expected)
		return createErr
	})
	return scope, err
}

func (c *hostIdentifyFreshSnapshotClient) Close() error {
	return c.CloseContext(context.Background())
}

func (c *hostIdentifyFreshSnapshotClient) CloseContext(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		return errPeerResolverSourceUnavailable
	}
	c.mu.Lock()
	firstClose := !c.closed
	if firstClose {
		c.closed = true
		c.cancel()
		for target, slot := range c.slots {
			slot.state.clearIfCurrent(slot.binding)
			delete(c.slots, target)
		}
	}
	closeDone := c.closeDone
	c.mu.Unlock()
	if firstClose && c.host != nil && c.notifiee != nil {
		c.host.Network().StopNotify(c.notifiee)
	}
	c.closeWaitOnce.Do(func() {
		go func() {
			c.active.Wait()
			close(closeDone)
		}()
	})
	select {
	case <-closeDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *hostIdentifyFreshSnapshotClient) beginFreshOperation(ctx context.Context) (context.Context, func(), error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, errPeerResolverSourceUnavailable
	}
	c.active.Add(1)
	lifecycleCtx := c.lifecycleCtx
	c.mu.Unlock()

	operationCtx, cancel := context.WithCancel(ctx)
	stopLifecycleCancellation := context.AfterFunc(lifecycleCtx, cancel)
	finish := func() {
		stopLifecycleCancellation()
		cancel()
		c.active.Done()
	}
	return operationCtx, finish, nil
}

func (c *hostIdentifyFreshSnapshotClient) connectionCandidates(target peer.ID) []network.Conn {
	connections := c.host.Network().ConnsToPeer(target)
	filtered := make([]network.Conn, 0, len(connections))
	for _, conn := range connections {
		if conn != nil && !conn.IsClosed() && conn.LocalPeer() == c.host.ID() && conn.RemotePeer() == target && conn.ID() != "" {
			filtered = append(filtered, conn)
		}
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		leftLimited := filtered[i].Stat().Limited
		rightLimited := filtered[j].Stat().Limited
		if leftLimited != rightLimited {
			return !leftLimited
		}
		return filtered[i].ID() < filtered[j].ID()
	})
	return filtered
}

func (c *hostIdentifyFreshSnapshotClient) bindConnection(
	conn network.Conn,
	binding peerIdentityConnection,
	round identifyObservationRound,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || round.hostInstanceID != c.hostInstanceID || round.networkRound == 0 ||
		conn == nil || conn.IsClosed() || conn.ID() != binding.connectionID ||
		conn.LocalPeer() != c.host.ID() || conn.RemotePeer() != binding.target {
		return errPeerResolverSourceUnavailable
	}
	slot := c.slots[binding.target]
	if slot == nil || slot.conn != conn || slot.binding != binding {
		if slot != nil {
			slot.state.clearIfCurrent(slot.binding)
		}
		slot = &hostIdentifyConnectionSlot{
			state:   &identifyConnectionState{},
			conn:    conn,
			binding: binding,
			round:   round,
		}
		c.slots[binding.target] = slot
	} else {
		slot.round = round
	}
	if err := slot.state.replace(binding); err != nil {
		return err
	}
	return nil
}

func (c *hostIdentifyFreshSnapshotClient) retireConnection(conn network.Conn) {
	if c == nil || conn == nil || conn.ID() == "" {
		return
	}
	binding := peerIdentityConnection{target: conn.RemotePeer(), connectionID: conn.ID()}
	c.mu.Lock()
	defer c.mu.Unlock()
	slot := c.slots[binding.target]
	if slot == nil || slot.conn != conn || slot.binding != binding {
		return
	}
	slot.state.clearIfCurrent(binding)
	delete(c.slots, binding.target)
}

func cloneIdentifyMultiaddrs(addrs []ma.Multiaddr) []ma.Multiaddr {
	cloned := make([]ma.Multiaddr, 0, len(addrs))
	for _, addr := range addrs {
		copyAddr, err := ma.NewMultiaddrBytes(addr.Bytes())
		if err == nil {
			cloned = append(cloned, copyAddr)
		}
	}
	return cloned
}
