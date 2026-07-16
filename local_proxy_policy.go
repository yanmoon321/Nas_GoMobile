package nasapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const proxyRecoveryFailureCooldown = 3 * time.Second
const proxyControlProbeResponseHeaderTimeout = 4 * time.Second
const proxyDefaultResponseHeaderTimeout = 300 * time.Second

// proxyResponseHeaderTimeout limits only the small, idempotent connection
// probe. Business requests retain the existing long response-header budget.
func proxyResponseHeaderTimeout(method, path string) time.Duration {
	if method == http.MethodPost && path == "/login/checkSuper" {
		return proxyControlProbeResponseHeaderTimeout
	}
	return proxyDefaultResponseHeaderTimeout
}

// classifyStreamError classifies stream errors for diagnostics and retry policy.
func classifyStreamError(err error) string {
	if err == nil {
		return ""
	}
	es := err.Error()
	switch {
	case strings.Contains(es, "dial backoff"):
		return "dial_backoff"
	case strings.Contains(es, "no active dial"):
		return "no_active_dial"
	case strings.Contains(es, "no good addresses"):
		return "no_good_addresses"
	case strings.Contains(es, "protocol") && strings.Contains(es, "not supported"):
		return "protocol_not_supported"
	default:
		return "unknown"
	}
}

func shouldRetryStreamOpen(class string) bool {
	switch class {
	case "dial_backoff", "no_active_dial", "no_good_addresses":
		return true
	default:
		return false
	}
}

func shouldRecoverProxyResponseHeader(method, path string, contentLength int64, err error) bool {
	isReplayableProbe := method == http.MethodPost && path == "/login/checkSuper"
	isReplayableRead := method == http.MethodGet || method == http.MethodHead
	if err == nil || contentLength != 0 || (!isReplayableRead && !isReplayableProbe) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "stream reset") ||
		strings.Contains(lower, "connection reset") ||
		strings.Contains(lower, "use of closed network connection")
}

var errProxyRecoveryCoolingDown = errors.New("proxy recovery is cooling down")

// proxyRecoveryCoordinator makes concurrent proxy failures share one
// destructive recovery attempt. A failed attempt is cooled down so request
// fan-out cannot repeatedly clear libp2p's dial backoff.
type proxyRecoveryCoordinator struct {
	mu          sync.Mutex
	inFlight    map[string]*proxyRecoveryAttempt
	retryAfter  map[string]time.Time
	cooldownFor time.Duration
}

type proxyRecoveryAttempt struct {
	done chan struct{}
	err  error
}

func newProxyRecoveryCoordinator(cooldown time.Duration) *proxyRecoveryCoordinator {
	return &proxyRecoveryCoordinator{cooldownFor: cooldown}
}

func (c *proxyRecoveryCoordinator) run(targetPeerID string, recoverOnce func() error) error {
	c.mu.Lock()
	if c.cooldownFor <= 0 {
		c.cooldownFor = proxyRecoveryFailureCooldown
	}
	if c.inFlight == nil {
		c.inFlight = make(map[string]*proxyRecoveryAttempt)
		c.retryAfter = make(map[string]time.Time)
	}
	if active := c.inFlight[targetPeerID]; active != nil {
		c.mu.Unlock()
		<-active.done
		return active.err
	}
	if retryAfter := c.retryAfter[targetPeerID]; time.Now().Before(retryAfter) {
		c.mu.Unlock()
		return fmt.Errorf("%w: target=%s retry_after=%s", errProxyRecoveryCoolingDown, targetPeerID, retryAfter.Format(time.RFC3339))
	}

	attempt := &proxyRecoveryAttempt{done: make(chan struct{})}
	c.inFlight[targetPeerID] = attempt
	c.mu.Unlock()

	err := recoverOnce()

	c.mu.Lock()
	attempt.err = err
	delete(c.inFlight, targetPeerID)
	if err != nil {
		c.retryAfter[targetPeerID] = time.Now().Add(c.cooldownFor)
	} else {
		delete(c.retryAfter, targetPeerID)
	}
	close(attempt.done)
	c.mu.Unlock()
	return err
}
