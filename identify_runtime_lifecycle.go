package nasapp

import (
	"fmt"
	"time"
)

const defaultHostIdentifyTTL = 2 * time.Minute

// ConfigurePeerResolverStorePath enables the persistent Identify resolver for
// this MobileNode. Platform bridges must call it before the first StartHost.
func (n *MobileNode) ConfigurePeerResolverStorePath(path string) error {
	if n == nil {
		return fmt.Errorf("mobile node unavailable")
	}
	n.lifecycleMu.Lock()
	defer n.lifecycleMu.Unlock()

	n.mu.RLock()
	hostPublished := n.h != nil || n.hostInstanceID != "" || n.identifyRuntime != nil || n.privateDHTRuntime != nil
	nodeUnavailable := n.nodeDisposing || n.nodeDisposed
	n.mu.RUnlock()
	if nodeUnavailable {
		return fmt.Errorf("mobile node is disposing or disposed")
	}
	if hostPublished {
		return fmt.Errorf("peer resolver store cannot change during a Host lifecycle")
	}

	store, err := newFilePeerRecordTombstoneStore(path)
	if err != nil {
		return fmt.Errorf("configure peer resolver store: %w", err)
	}
	if n.peerResolverTombstoneStore != nil {
		if n.peerResolverTombstoneStorePath == store.path {
			return nil
		}
		return fmt.Errorf("peer resolver store is already configured")
	}
	n.peerResolverTombstoneStore = store
	n.peerResolverTombstoneStorePath = store.path
	return nil
}
