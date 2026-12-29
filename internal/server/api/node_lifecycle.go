package api

import (
	"context"

	"gpuworks.ai/gpuworks/internal/server/deployment"
	"gpuworks.ai/gpuworks/internal/server/store"
)

// nodeStopGates collects the node stop gates compiled extensions registered
// alongside their API routes. A server with no such extension has none.
func (a *apiHandlers) nodeStopGates() []deployment.NodeStopGate {
	var out []deployment.NodeStopGate
	for _, ext := range a.d.Extensions.Extensions {
		if gate, ok := ext.(deployment.NodeStopGate); ok {
			out = append(out, gate)
		}
	}
	return out
}

// notifyNodeScheduling reports a successful scheduling change to compiled
// extensions. It never changes the response: the core store write already
// happened, and the extension owns any retry of its own persisted work.
func (a *apiHandlers) notifyNodeScheduling(ctx context.Context, node *store.Node, actor string) {
	for _, ext := range a.d.Extensions.Extensions {
		if observer, ok := ext.(deployment.NodeLifecycleObserver); ok {
			observer.NodeSchedulingChanged(ctx, node, actor)
		}
	}
}

// notifyNodeDeleted reports a successful node removal to compiled extensions
// so they can drop per-node maintenance state.
func (a *apiHandlers) notifyNodeDeleted(ctx context.Context, nodeUUID, actor string) {
	for _, ext := range a.d.Extensions.Extensions {
		if observer, ok := ext.(deployment.NodeLifecycleObserver); ok {
			observer.NodeDeleted(ctx, nodeUUID, actor)
		}
	}
}
