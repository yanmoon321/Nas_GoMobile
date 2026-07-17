package nasapp

import (
	"context"
	"errors"
	"math"
	"sync"
)

var (
	errIdentifyNetworkRoundUnavailable     = errors.New("identify network round unavailable")
	errIdentifyNetworkRoundHostMismatch    = errors.New("identify network round host mismatch")
	errIdentifyNetworkRoundStale           = errors.New("identify network round stale")
	errIdentifyNetworkRoundOverflow        = errors.New("identify network round overflow")
	errIdentifyNetworkTransitionInProgress = errors.New("identify network transition in progress")
)

type identifyNetworkTransition struct {
	round identifyObservationRound
	id    uint64
}

// identifyNetworkRoundState prevents Identify observations from crossing a
// network transition. Its zero value is ready for use.
type identifyNetworkRoundState struct {
	initOnce sync.Once
	mu       sync.Mutex

	round         identifyObservationRound
	transitioning bool
	poisoned      bool
	transitionID  uint64
	activeCommits int
	drained       chan struct{}
}

func newIdentifyNetworkRoundState() *identifyNetworkRoundState {
	return &identifyNetworkRoundState{}
}

func (s *identifyNetworkRoundState) initialize() {
	s.initOnce.Do(func() {
		s.drained = make(chan struct{})
		close(s.drained)
	})
}

func (s *identifyNetworkRoundState) start(hostInstanceID string) (identifyObservationRound, error) {
	if s == nil || hostInstanceID == "" {
		return identifyObservationRound{}, errIdentifyNetworkRoundUnavailable
	}
	s.initialize()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.transitioning || s.poisoned {
		return identifyObservationRound{}, errIdentifyNetworkRoundUnavailable
	}
	if s.round.hostInstanceID != "" {
		if s.round.hostInstanceID != hostInstanceID {
			return identifyObservationRound{}, errIdentifyNetworkRoundHostMismatch
		}
		return s.round, nil
	}
	s.round = identifyObservationRound{hostInstanceID: hostInstanceID, networkRound: 1}
	return s.round, nil
}

func (s *identifyNetworkRoundState) current() identifyObservationRound {
	if s == nil {
		return identifyObservationRound{}
	}
	s.initialize()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.transitioning {
		return identifyObservationRound{}
	}
	return s.round
}

// withCurrent runs commit only while expected is the current stable round.
// The callback must be a short, synchronous commit and must not call lifecycle
// methods on this state. Cleanup is internal, so return or panic cannot leak.
func (s *identifyNetworkRoundState) withCurrent(
	ctx context.Context,
	expected identifyObservationRound,
	commit func() error,
) error {
	if s == nil || ctx == nil || commit == nil || expected.hostInstanceID == "" || expected.networkRound == 0 {
		return errIdentifyNetworkRoundUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.initialize()
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.round != expected {
		s.mu.Unlock()
		return errIdentifyNetworkRoundStale
	}
	if s.transitioning {
		s.mu.Unlock()
		return errIdentifyNetworkRoundUnavailable
	}
	if s.activeCommits == 0 {
		s.drained = make(chan struct{})
	}
	s.activeCommits++
	s.mu.Unlock()

	defer s.finishCommit()
	return commit()
}

// beginTransition grants one caller a unique transition capability and closes
// the round immediately. The owner must call awaitTransition before side effects.
// Production callers must serialize transition side effects and stop under the
// Host lifecycle lock; this primitive only guards observation commits.
func (s *identifyNetworkRoundState) beginTransition(
	ctx context.Context,
	hostInstanceID string,
) (identifyNetworkTransition, error) {
	if s == nil || ctx == nil || hostInstanceID == "" {
		return identifyNetworkTransition{}, errIdentifyNetworkRoundUnavailable
	}
	if err := ctx.Err(); err != nil {
		return identifyNetworkTransition{}, err
	}
	s.initialize()
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return identifyNetworkTransition{}, err
	}
	if s.round.hostInstanceID == "" || s.round.networkRound == 0 {
		s.mu.Unlock()
		return identifyNetworkTransition{}, errIdentifyNetworkRoundUnavailable
	}
	if s.round.hostInstanceID != hostInstanceID {
		s.mu.Unlock()
		return identifyNetworkTransition{}, errIdentifyNetworkRoundHostMismatch
	}
	if s.transitioning {
		s.mu.Unlock()
		return identifyNetworkTransition{}, errIdentifyNetworkTransitionInProgress
	}
	if s.round.networkRound == math.MaxUint64 || s.transitionID == math.MaxUint64 {
		s.round = identifyObservationRound{}
		s.transitioning = true
		s.poisoned = true
		s.mu.Unlock()
		return identifyNetworkTransition{}, errIdentifyNetworkRoundOverflow
	}
	s.round.networkRound++
	s.transitionID++
	s.transitioning = true
	transition := identifyNetworkTransition{round: s.round, id: s.transitionID}
	s.mu.Unlock()
	return transition, nil
}

func (s *identifyNetworkRoundState) awaitTransition(
	ctx context.Context,
	transition identifyNetworkTransition,
) error {
	if s == nil || ctx == nil || transition.round.hostInstanceID == "" || transition.round.networkRound == 0 || transition.id == 0 {
		return errIdentifyNetworkRoundUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.initialize()
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if !s.transitionMatchesLocked(transition) {
		s.mu.Unlock()
		return errIdentifyNetworkRoundStale
	}
	drained := s.drained
	s.mu.Unlock()

	select {
	case <-drained:
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.transitionMatchesLocked(transition) || s.activeCommits != 0 {
			return errIdentifyNetworkRoundStale
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *identifyNetworkRoundState) finishTransition(transition identifyNetworkTransition) error {
	if s == nil || transition.round.hostInstanceID == "" || transition.round.networkRound == 0 || transition.id == 0 {
		return errIdentifyNetworkRoundUnavailable
	}
	s.initialize()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.transitionMatchesLocked(transition) {
		return errIdentifyNetworkRoundStale
	}
	if s.activeCommits != 0 {
		return errIdentifyNetworkRoundUnavailable
	}
	s.transitioning = false
	return nil
}

// stop invalidates the published token before consulting ctx. Context only
// bounds waiting for already accepted commits; it cannot preserve a ghost token.
func (s *identifyNetworkRoundState) stop(ctx context.Context, hostInstanceID string) error {
	if s == nil {
		return nil
	}
	s.initialize()
	s.mu.Lock()
	mismatch := s.round.hostInstanceID != "" && (hostInstanceID == "" || s.round.hostInstanceID != hostInstanceID)
	s.round = identifyObservationRound{}
	s.transitioning = true
	s.advanceTransitionIDLocked()
	drained := s.drained
	if s.activeCommits == 0 {
		if s.poisoned {
			s.mu.Unlock()
			if mismatch {
				return errIdentifyNetworkRoundHostMismatch
			}
			return nil
		}
		s.transitioning = false
		s.mu.Unlock()
		if mismatch {
			return errIdentifyNetworkRoundHostMismatch
		}
		return nil
	}
	s.mu.Unlock()

	if ctx == nil {
		return errIdentifyNetworkRoundUnavailable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-drained:
		s.mu.Lock()
		if s.round == (identifyObservationRound{}) && s.activeCommits == 0 && !s.poisoned {
			s.transitioning = false
		}
		s.mu.Unlock()
		if mismatch {
			return errIdentifyNetworkRoundHostMismatch
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *identifyNetworkRoundState) transitionMatchesLocked(transition identifyNetworkTransition) bool {
	return s.transitioning && s.transitionID == transition.id && s.round == transition.round
}

func (s *identifyNetworkRoundState) advanceTransitionIDLocked() {
	if s.transitionID < math.MaxUint64 {
		s.transitionID++
	}
}

func (s *identifyNetworkRoundState) finishCommit() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.activeCommits--
	if s.activeCommits == 0 {
		close(s.drained)
	}
}
