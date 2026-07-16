package nasapp

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
)

var errRelayReconnectCoolingDown = errors.New("relay reconnect cooling down")

const (
	relayRouteReadinessAttempts = 3
	relayRouteReadinessDelay    = 500 * time.Millisecond
)

func isNetworkRouteBecomingReadyError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "network is unreachable") ||
		strings.Contains(lower, "no route to host")
}

func hostScopedRecoveryKey(hostInstanceID string, parts ...string) string {
	values := make([]string, 0, len(parts)+1)
	values = append(values, strings.TrimSpace(hostInstanceID))
	for _, part := range parts {
		values = append(values, strings.TrimSpace(part))
	}
	return strings.Join(values, "|")
}

// retryRelayDialWhileRouteIsBecomingReady absorbs the short interval where
// Android reports a new network before the kernel can route sockets through it.
// The owning connection attempt remains the cancellation and event boundary.
func retryRelayDialWhileRouteIsBecomingReady(
	ctx context.Context,
	maxAttempts int,
	delay time.Duration,
	dial func(context.Context) error,
) error {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		err = dial(ctx)
		if err == nil || !isNetworkRouteBecomingReadyError(err) || attempt == maxAttempts {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		}
	}
	return err
}

type relayReconnectCall struct {
	done chan struct{}
	err  error
}

// relayReconnectGate bounds destructive reconnects for one relay and network
// fingerprint. It does not own connection state or publish path events.
type relayReconnectGate struct {
	mu         sync.Mutex
	cooldown   time.Duration
	inFlight   map[string]*relayReconnectCall
	retryAfter map[string]time.Time
}

func newRelayReconnectGate(cooldown time.Duration) *relayReconnectGate {
	return &relayReconnectGate{
		cooldown:   cooldown,
		inFlight:   make(map[string]*relayReconnectCall),
		retryAfter: make(map[string]time.Time),
	}
}

func (g *relayReconnectGate) run(ctx context.Context, key string, reconnect func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	g.mu.Lock()
	if deadline := g.retryAfter[key]; !deadline.IsZero() && time.Now().Before(deadline) {
		g.mu.Unlock()
		return errRelayReconnectCoolingDown
	}
	if call := g.inFlight[key]; call != nil {
		g.mu.Unlock()
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := &relayReconnectCall{done: make(chan struct{})}
	g.inFlight[key] = call
	g.mu.Unlock()

	call.err = reconnect(ctx)
	g.mu.Lock()
	if call.err != nil && !errors.Is(call.err, context.Canceled) {
		g.retryAfter[key] = time.Now().Add(g.cooldown)
	} else {
		delete(g.retryAfter, key)
	}
	delete(g.inFlight, key)
	close(call.done)
	g.mu.Unlock()
	return call.err
}
