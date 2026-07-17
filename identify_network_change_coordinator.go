package nasapp

import (
	"context"
	"errors"
	"sync"
)

var errIdentifyNetworkChangeModeMismatch = errors.New("identify network change mode mismatch")

type identifyRefreshMode uint8

const (
	identifyRefreshModeManual identifyRefreshMode = iota + 1
	identifyRefreshModeNetworkChange
)

type identifyCandidateInvalidator interface {
	invalidateIdentifyCandidates() (int, error)
}

type identifyNetworkChangePhase uint8

const (
	identifyNetworkChangeAwait identifyNetworkChangePhase = iota + 1
	identifyNetworkChangeInvalidate
	identifyNetworkChangeRefresh
	identifyNetworkChangeFinish
)

type pendingIdentifyNetworkChange struct {
	transition identifyNetworkTransition
	mode       identifyRefreshMode
	phase      identifyNetworkChangePhase
	failure    error
	running    bool
	done       chan struct{}
	cancel     context.CancelFunc
	result     error
}

// identifyNetworkChangeCoordinator owns one resumable network transition.
// Overlapping callers join the same attempt; external refresh work runs
// outside the state lock and must honor the supplied context.
type identifyNetworkChangeCoordinator struct {
	mu          sync.Mutex
	rounds      *identifyNetworkRoundState
	invalidator identifyCandidateInvalidator
	hostID      string
	pending     *pendingIdentifyNetworkChange
	stopping    bool
	stopped     bool
	stopGate    chan struct{}
}

func newIdentifyNetworkChangeCoordinator(
	rounds *identifyNetworkRoundState,
	invalidator identifyCandidateInvalidator,
	hostInstanceID string,
) (*identifyNetworkChangeCoordinator, error) {
	if rounds == nil || isNilResolverDependency(invalidator) || hostInstanceID == "" {
		return nil, errResolvedPeerRecordInvalid
	}
	current := rounds.current()
	if current.hostInstanceID != hostInstanceID || current.networkRound == 0 {
		return nil, errIdentifyNetworkRoundUnavailable
	}
	stopGate := make(chan struct{}, 1)
	stopGate <- struct{}{}
	return &identifyNetworkChangeCoordinator{
		rounds:      rounds,
		invalidator: invalidator,
		hostID:      hostInstanceID,
		stopGate:    stopGate,
	}, nil
}

func (c *identifyNetworkChangeCoordinator) run(
	ctx context.Context,
	mode identifyRefreshMode,
	refresh func(context.Context) error,
) error {
	if c == nil || ctx == nil || refresh == nil ||
		(mode != identifyRefreshModeManual && mode != identifyRefreshModeNetworkChange) {
		return errResolvedPeerRecordInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	c.mu.Lock()
	if c.stopping || c.stopped {
		c.mu.Unlock()
		return errIdentifyNetworkRoundUnavailable
	}
	pending := c.pending
	if pending == nil {
		transition, err := c.rounds.beginTransition(ctx, c.hostID)
		if err != nil {
			c.mu.Unlock()
			return err
		}
		pending = &pendingIdentifyNetworkChange{
			transition: transition,
			mode:       mode,
			phase:      identifyNetworkChangeAwait,
		}
		c.pending = pending
	} else if pending.mode != mode {
		c.mu.Unlock()
		return errIdentifyNetworkChangeModeMismatch
	}
	if pending.running {
		done := pending.done
		c.mu.Unlock()
		select {
		case <-done:
			return pending.result
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if pending.failure != nil {
		err := pending.failure
		c.mu.Unlock()
		return err
	}
	operationCtx, cancel := context.WithCancel(ctx)
	pending.running = true
	pending.done = make(chan struct{})
	pending.cancel = cancel
	pending.result = nil
	c.mu.Unlock()

	result, stickyFailure := c.execute(operationCtx, pending, refresh)
	c.mu.Lock()
	if stickyFailure {
		pending.failure = result
	}
	pending.result = result
	pending.running = false
	pending.cancel = nil
	close(pending.done)
	if result == nil && c.pending == pending {
		c.pending = nil
	}
	c.mu.Unlock()
	cancel()
	return result
}

func (c *identifyNetworkChangeCoordinator) execute(
	ctx context.Context,
	pending *pendingIdentifyNetworkChange,
	refresh func(context.Context) error,
) (error, bool) {
	for {
		if err := ctx.Err(); err != nil {
			return err, false
		}
		switch pending.phase {
		case identifyNetworkChangeAwait:
			if err := c.rounds.awaitTransition(ctx, pending.transition); err != nil {
				return err, false
			}
			pending.phase = identifyNetworkChangeInvalidate
		case identifyNetworkChangeInvalidate:
			if _, err := c.invalidator.invalidateIdentifyCandidates(); err != nil {
				return err, true
			}
			pending.phase = identifyNetworkChangeRefresh
		case identifyNetworkChangeRefresh:
			if err := refresh(ctx); err != nil {
				return err, false
			}
			pending.phase = identifyNetworkChangeFinish
		case identifyNetworkChangeFinish:
			if err := c.rounds.finishTransition(pending.transition); err != nil {
				return err, false
			}
			return nil, false
		default:
			return errIdentifyNetworkRoundUnavailable, false
		}
	}
}

func (c *identifyNetworkChangeCoordinator) stop(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		return errIdentifyNetworkRoundUnavailable
	}
	select {
	case <-c.stopGate:
		defer func() { c.stopGate <- struct{}{} }()
	case <-ctx.Done():
		return ctx.Err()
	}

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}
	c.stopping = true
	pending := c.pending
	if pending != nil && pending.running {
		pending.cancel()
		done := pending.done
		c.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	} else {
		c.mu.Unlock()
	}

	if err := c.rounds.stop(ctx, c.hostID); err != nil {
		return err
	}
	c.mu.Lock()
	c.pending = nil
	c.stopped = true
	c.mu.Unlock()
	return nil
}
