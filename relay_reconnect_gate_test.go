package nasapp

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestRelayReconnectGateCoalescesSameNetwork(t *testing.T) {
	gate := newRelayReconnectGate(time.Second)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	reconnect := func(context.Context) error {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return nil
	}

	firstDone := make(chan error, 1)
	go func() { firstDone <- gate.run(context.Background(), "relay|10.0.0.2", reconnect) }()
	<-started
	secondDone := make(chan error, 1)
	go func() { secondDone <- gate.run(context.Background(), "relay|10.0.0.2", reconnect) }()

	select {
	case err := <-secondDone:
		t.Fatalf("joined reconnect returned before leader: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("leader reconnect error = %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("joined reconnect error = %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("reconnect calls = %d, want 1", got)
	}
}

func TestRelayReconnectGateAppliesFailureCooldown(t *testing.T) {
	gate := newRelayReconnectGate(time.Minute)
	wantErr := errors.New("relay dial failed")
	var calls atomic.Int32
	reconnect := func(context.Context) error {
		calls.Add(1)
		return wantErr
	}

	if err := gate.run(context.Background(), "relay|10.0.0.2", reconnect); !errors.Is(err, wantErr) {
		t.Fatalf("first reconnect error = %v, want %v", err, wantErr)
	}
	if err := gate.run(context.Background(), "relay|10.0.0.2", reconnect); !errors.Is(err, errRelayReconnectCoolingDown) {
		t.Fatalf("second reconnect error = %v, want cooldown", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("reconnect calls = %d, want 1 during cooldown", got)
	}
}

func TestRelayReconnectGateSkipsCancelledAttempt(t *testing.T) {
	gate := newRelayReconnectGate(time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var calls atomic.Int32

	err := gate.run(ctx, "relay|10.0.0.2", func(context.Context) error {
		calls.Add(1)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("gate error = %v, want context.Canceled", err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("reconnect calls = %d, want 0 for cancelled attempt", got)
	}
}

func TestRelayReconnectCooldownHasStableTransportClassification(t *testing.T) {
	issue, detail := classifyTransportIssue(
		fmt.Errorf("连接中继失败: %w", errRelayReconnectCoolingDown),
	)
	if issue != "relayUnavailable" || detail != "relay_cooldown" {
		t.Fatalf("classification = %s/%s, want relayUnavailable/relay_cooldown", issue, detail)
	}
}

func TestRetryRelayDialWhileNetworkRouteIsBecomingReady(t *testing.T) {
	var calls atomic.Int32
	err := retryRelayDialWhileRouteIsBecomingReady(
		context.Background(),
		4,
		time.Millisecond,
		func(context.Context) error {
			if calls.Add(1) < 3 {
				return errors.New("dial tcp4 8.138.0.243:31003: connect: network is unreachable")
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("route readiness retry error = %v, want success", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("route readiness retry calls = %d, want 3", got)
	}
}

func TestRetryRelayDialDoesNotRetryNonRouteFailure(t *testing.T) {
	wantErr := errors.New("relay reservation rate limit")
	var calls atomic.Int32
	err := retryRelayDialWhileRouteIsBecomingReady(
		context.Background(),
		4,
		time.Millisecond,
		func(context.Context) error {
			calls.Add(1)
			return wantErr
		},
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("non-route error = %v, want %v", err, wantErr)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("non-route retry calls = %d, want 1", got)
	}
}

func TestRetryRelayDialStopsDuringRouteReadinessDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	firstCall := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- retryRelayDialWhileRouteIsBecomingReady(
			ctx,
			4,
			time.Minute,
			func(context.Context) error {
				close(firstCall)
				return errors.New("sendmsg: network is unreachable")
			},
		)
	}()
	<-firstCall
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled route retry error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("route readiness retry ignored cancellation")
	}
}

func TestHostScopedRecoveryKeyDoesNotCarryCooldownIntoNewHost(t *testing.T) {
	keyA := hostScopedRecoveryKey("host-a", "relay", "192.168.0.133")
	keyB := hostScopedRecoveryKey("host-b", "relay", "192.168.0.133")
	if keyA == keyB {
		t.Fatalf("host-scoped recovery keys are equal: %q", keyA)
	}

	gate := newRelayReconnectGate(time.Minute)
	wantErr := errors.New("old host route failed")
	if err := gate.run(context.Background(), keyA, func(context.Context) error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("old host reconnect error = %v, want %v", err, wantErr)
	}
	var newHostCalls atomic.Int32
	if err := gate.run(context.Background(), keyB, func(context.Context) error {
		newHostCalls.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("new host reconnect inherited old cooldown: %v", err)
	}
	if got := newHostCalls.Load(); got != 1 {
		t.Fatalf("new host reconnect calls = %d, want 1", got)
	}

	proxyRecovery := newProxyRecoveryCoordinator(time.Minute)
	if err := proxyRecovery.run(keyA, func() error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("old host proxy recovery error = %v, want %v", err, wantErr)
	}
	newHostCalls.Store(0)
	if err := proxyRecovery.run(keyB, func() error {
		newHostCalls.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("new host proxy recovery inherited old cooldown: %v", err)
	}
	if got := newHostCalls.Load(); got != 1 {
		t.Fatalf("new host proxy recovery calls = %d, want 1", got)
	}
}
