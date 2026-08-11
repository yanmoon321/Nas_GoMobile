package nasapp

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

type retryableCloseHost struct {
	host.Host
	fail bool
}

func (h *retryableCloseHost) Close() error {
	if h.fail {
		return errors.New("injected Host close failure")
	}
	return h.Host.Close()
}

func configureIdentifyRuntimeForTest(t *testing.T, node *MobileNode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "resolver-tombstones.json")
	if err := node.ConfigurePeerResolverStorePath(path); err != nil {
		t.Fatalf("ConfigurePeerResolverStorePath() error = %v", err)
	}
	return path
}

func TestConfiguredStartHostPublishesAndReusesOneIdentifyRuntime(t *testing.T) {
	node := NewMobileNode()
	configureIdentifyRuntimeForTest(t, node)
	defer node.Stop()

	first, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("first StartHost() error = %v", err)
	}
	node.mu.RLock()
	firstHost := node.h
	firstRuntime := node.identifyRuntime
	node.mu.RUnlock()
	if firstHost == nil || firstRuntime == nil {
		t.Fatalf("published lifecycle host=%v runtime=%v; want both", firstHost != nil, firstRuntime != nil)
	}
	if firstRuntime.hostInstanceID != first.HostInstanceID {
		t.Fatalf("runtime host ID = %q, StartHost ID = %q", firstRuntime.hostInstanceID, first.HostInstanceID)
	}

	second, err := node.StartHost(nil)
	if err != nil {
		t.Fatalf("second StartHost() error = %v", err)
	}
	node.mu.RLock()
	secondHost := node.h
	secondRuntime := node.identifyRuntime
	node.mu.RUnlock()
	if secondHost != firstHost || secondRuntime != firstRuntime {
		t.Fatal("hot restart replaced the running Host or Identify runtime")
	}
	if second.HostInstanceID != first.HostInstanceID {
		t.Fatalf("hot restart host IDs = %q, %q", first.HostInstanceID, second.HostInstanceID)
	}
}

func TestConfiguredStorePathIsImmutableAfterHostPublication(t *testing.T) {
	node := NewMobileNode()
	path := configureIdentifyRuntimeForTest(t, node)
	defer node.Stop()
	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	if err := node.ConfigurePeerResolverStorePath(path); err == nil {
		t.Fatal("configuration after StartHost succeeded; want lifecycle rejection")
	}
	if err := node.ConfigurePeerResolverStorePath(filepath.Join(t.TempDir(), "other.json")); err == nil {
		t.Fatal("store replacement after StartHost succeeded; want lifecycle rejection")
	}
}

func TestConfiguredStorePathIsIdempotentOnlyBeforeHostPublication(t *testing.T) {
	node := NewMobileNode()
	path := configureIdentifyRuntimeForTest(t, node)
	if err := node.ConfigurePeerResolverStorePath(path); err != nil {
		t.Fatalf("same pre-Host configuration error = %v", err)
	}
	if err := node.ConfigurePeerResolverStorePath(filepath.Join(t.TempDir(), "other.json")); err == nil {
		t.Fatal("different pre-Host store replacement succeeded")
	}
}

func TestConfiguredHotRestartRejectsHostWithoutMatchingRuntime(t *testing.T) {
	node := NewMobileNode()
	configureIdentifyRuntimeForTest(t, node)
	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	node.mu.Lock()
	runtime := node.identifyRuntime
	node.identifyRuntime = nil
	node.mu.Unlock()
	if _, err := node.StartHost(nil); err == nil {
		t.Fatal("hot restart accepted a Host without its configured runtime")
	}
	node.mu.Lock()
	node.identifyRuntime = runtime
	node.mu.Unlock()
	node.Stop()
}

func TestConfiguredStopRejectsHostWithoutMatchingRuntime(t *testing.T) {
	node := NewMobileNode()
	configureIdentifyRuntimeForTest(t, node)
	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	node.mu.Lock()
	runtime := node.identifyRuntime
	node.identifyRuntime = nil
	host := node.h
	hostInstanceID := node.hostInstanceID
	node.mu.Unlock()
	if err := node.stopWithContext(context.Background()); err == nil {
		t.Fatal("Stop accepted a configured Host without its runtime")
	}
	node.mu.RLock()
	retainedHost := node.h
	retainedHostID := node.hostInstanceID
	node.mu.RUnlock()
	if retainedHost != host || retainedHostID != hostInstanceID {
		t.Fatal("failed Stop detached the damaged lifecycle")
	}
	node.mu.Lock()
	node.identifyRuntime = runtime
	node.mu.Unlock()
	node.Stop()
}

func TestConfiguredRefreshSeparatesManualAndNetworkChangeRounds(t *testing.T) {
	node := NewMobileNode()
	configureIdentifyRuntimeForTest(t, node)
	defer node.Stop()
	if _, err := node.StartHost(nil); err != nil {
		t.Fatalf("StartHost() error = %v", err)
	}
	node.mu.RLock()
	runtime := node.identifyRuntime
	node.mu.RUnlock()
	initial := runtime.currentRound()

	if err := node.RefreshListenAddrs(); err != nil {
		t.Fatalf("RefreshListenAddrs() error = %v", err)
	}
	if got := runtime.currentRound(); got != initial {
		t.Fatalf("manual refresh advanced round from %+v to %+v", initial, got)
	}
	if err := node.RefreshListenAddrsForNetworkChange(); err != nil {
		t.Fatalf("RefreshListenAddrsForNetworkChange() error = %v", err)
	}
	if got := runtime.currentRound(); got.hostInstanceID != initial.hostInstanceID || got.networkRound != initial.networkRound+1 {
		t.Fatalf("network refresh round = %+v, want host=%q round=%d", got, initial.hostInstanceID, initial.networkRound+1)
	}
}

func TestStopWithContextKeepsPublishedLifecycleWhenRuntimeDrainTimesOut(t *testing.T) {
	local := newIdentifyAdapterTestHost(t)
	remote := newIdentifyAdapterTestHost(t)
	connectIdentifyAdapterTestHosts(t, local, remote)
	runtime := newIdentifyHostRuntimeForTest(t, local)
	node := NewMobileNode()
	node.mu.Lock()
	node.h = local
	node.hostInstanceID = runtime.hostInstanceID
	node.identifyRuntime = runtime
	node.mu.Unlock()

	sourceResult, err := runtime.source.resolve(context.Background(), remote.ID(), peerResolverSourceQuery{
		observationEpoch: 1,
		sourceVersion:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- sourceResult.identifyScope.run(context.Background(), func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		})
	}()
	<-commitStarted

	closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := node.stopWithContext(closeCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first stop = %v, want deadline", err)
	}
	if _, err := node.StartHost(nil); err == nil {
		t.Fatal("hot restart accepted a closing Identify runtime")
	}
	node.mu.RLock()
	retainedHost := node.h
	retainedRuntime := node.identifyRuntime
	retainedHostID := node.hostInstanceID
	node.mu.RUnlock()
	if retainedHost != local || retainedRuntime != runtime || retainedHostID != runtime.hostInstanceID {
		t.Fatal("timed out Stop detached or replaced the closing Host lifecycle")
	}
	if len(local.Network().ConnsToPeer(peer.ID(remote.ID()))) != 1 {
		t.Fatal("timed out Stop modified Host connections")
	}

	close(releaseCommit)
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := node.stopWithContext(context.Background()); err != nil {
		t.Fatalf("retry stop: %v", err)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.h != nil || node.identifyRuntime != nil || node.hostInstanceID != "" {
		t.Fatal("successful retry did not clear the completed Host lifecycle")
	}
}

func TestStopWithResultRetainsHostUntilHostCloseSucceeds(t *testing.T) {
	base := newIdentifyAdapterTestHost(t)
	h := &retryableCloseHost{Host: base, fail: true}
	node := NewMobileNode()
	node.mu.Lock()
	node.h = h
	node.hostInstanceID = "host-close-retry"
	node.mu.Unlock()

	if err := node.StopWithResult(); err == nil {
		t.Fatal("StopWithResult swallowed Host close failure")
	}
	node.mu.RLock()
	retainedHost := node.h
	retainedHostID := node.hostInstanceID
	stopping := node.hostStopping
	node.mu.RUnlock()
	if retainedHost != h || retainedHostID != "host-close-retry" || !stopping {
		t.Fatal("failed Host close did not retain one stopping lifecycle")
	}
	if _, err := node.StartHost(nil); err == nil {
		t.Fatal("hot restart accepted a Host whose close must be retried")
	}

	h.fail = false
	if err := node.StopWithResult(); err != nil {
		t.Fatalf("retry StopWithResult() error = %v", err)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.h != nil || node.hostInstanceID != "" || node.hostStopping {
		t.Fatal("successful Host close retry did not publish stopped state")
	}
}

func TestNetworkRefreshCancellationStopsBeforePublishingNewLANIP(t *testing.T) {
	h := newIdentifyAdapterTestHost(t)
	ctx, cancel := context.WithCancel(context.Background())
	resolved := false
	err := refreshListenAddrsOnlyWithContext(
		ctx,
		h,
		4001,
		4001,
		"refresh-cancel",
		"192.0.2.1",
		func() string {
			resolved = true
			return "192.0.2.2"
		},
		func(host.Host, int, int, string) error {
			cancel()
			return nil
		},
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("refresh error = %v, want cancellation", err)
	}
	if resolved {
		t.Fatal("cancelled refresh resolved or published the next LAN address")
	}
}

func TestDisposeWithResultStopsDispatcherAndRejectsRestart(t *testing.T) {
	node := NewMobileNode()
	if err := node.DisposeWithResult(); err != nil {
		t.Fatalf("DisposeWithResult() error = %v", err)
	}
	select {
	case <-node.pathEventDone:
	case <-time.After(time.Second):
		t.Fatal("path event dispatcher survived MobileNode disposal")
	}
	if _, err := node.StartHost(nil); err == nil {
		t.Fatal("disposed MobileNode accepted StartHost")
	}
	if err := node.ConfigurePeerResolverStorePath(filepath.Join(t.TempDir(), "late.json")); err == nil {
		t.Fatal("disposed MobileNode accepted resolver store configuration")
	}
	if err := node.DisposeWithResult(); err != nil {
		t.Fatalf("idempotent DisposeWithResult() error = %v", err)
	}
}
