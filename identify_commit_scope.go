package nasapp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/libp2p/go-libp2p/core/peer"
)

var errIdentifyCommitScopeConsumed = errors.New("identify commit scope already consumed")

type peerIdentityConnection struct {
	target       peer.ID
	connectionID string
}

// identifyConnectionState serializes replacement of one authenticated
// connection with record commits derived from that connection.
type identifyConnectionState struct {
	mu      sync.Mutex
	current peerIdentityConnection
}

func (s *identifyConnectionState) replace(current peerIdentityConnection) error {
	if s == nil || !validPeerIdentityConnection(current) {
		return errResolvedPeerRecordInvalid
	}
	s.mu.Lock()
	s.current = current
	s.mu.Unlock()
	return nil
}

func (s *identifyConnectionState) clear() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.current = peerIdentityConnection{}
	s.mu.Unlock()
}

func (s *identifyConnectionState) clearIfCurrent(expected peerIdentityConnection) bool {
	if s == nil || !validPeerIdentityConnection(expected) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current != expected {
		return false
	}
	s.current = peerIdentityConnection{}
	return true
}

func (s *identifyConnectionState) withCurrent(expected peerIdentityConnection, commit func() error) error {
	if s == nil || !validPeerIdentityConnection(expected) || commit == nil {
		return errResolvedPeerRecordInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current != expected {
		return errPeerResolverSourceUnavailable
	}
	return commit()
}

func validPeerIdentityConnection(connection peerIdentityConnection) bool {
	if connection.connectionID == "" {
		return false
	}
	_, err := peer.IDFromBytes([]byte(connection.target))
	return err == nil
}

// identifyCommitScope is a synchronous, one-shot capability. It never exposes
// round or connection releases to Resolver or source adapters.
type identifyCommitScope struct {
	rounds      *identifyNetworkRoundState
	round       identifyObservationRound
	connections *identifyConnectionState
	connection  peerIdentityConnection
	consumed    *atomic.Bool
}

func newIdentifyCommitScope(
	rounds *identifyNetworkRoundState,
	round identifyObservationRound,
	connections *identifyConnectionState,
	connection peerIdentityConnection,
) (identifyCommitScope, error) {
	if rounds == nil || round.hostInstanceID == "" || round.networkRound == 0 || connections == nil || !validPeerIdentityConnection(connection) {
		return identifyCommitScope{}, errResolvedPeerRecordInvalid
	}
	return identifyCommitScope{
		rounds:      rounds,
		round:       round,
		connections: connections,
		connection:  connection,
		consumed:    &atomic.Bool{},
	}, nil
}

func (s identifyCommitScope) matches(target peer.ID, connectionID string, round identifyObservationRound) bool {
	return s.rounds != nil && s.connections != nil && s.consumed != nil && s.round == round &&
		s.connection == (peerIdentityConnection{target: target, connectionID: connectionID})
}

func (s identifyCommitScope) run(ctx context.Context, commit func() error) error {
	if ctx == nil || commit == nil || !s.matches(s.connection.target, s.connection.connectionID, s.round) {
		return errResolvedPeerRecordInvalid
	}
	if !s.consumed.CompareAndSwap(false, true) {
		return errIdentifyCommitScopeConsumed
	}
	return s.rounds.withCurrent(ctx, s.round, func() error {
		return s.connections.withCurrent(s.connection, func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return commit()
		})
	})
}
