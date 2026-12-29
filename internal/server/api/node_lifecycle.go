package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"gpuworks.ai/gpuworks/internal/server/deployment"
	"gpuworks.ai/gpuworks/internal/server/messages"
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

// allowProviderNodeStop runs the same node stop gates as DELETE /nodes for a
// cloud instance that is linked to a GPUWorks node. Power-off and release
// used to go straight to the vendor and could destroy a node's Mooncake client
// without draining it.
func (a *apiHandlers) allowProviderNodeStop(
	ctx context.Context, providerID uint, externalID, actor string, force, administrator bool,
	purpose deployment.NodeStopPurpose,
) error {
	if a.d.Store == nil {
		return nil
	}
	instance, err := a.d.Store.ProviderInstanceByExternalID(providerID, externalID)
	if err != nil {
		return fmt.Errorf("read provider instance's linked node: %w", err)
	}
	if instance == nil || instance.NodeID == 0 {
		return nil
	}
	node, err := a.d.Store.NodeByID(instance.NodeID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the node linked to the provider instance: %w", err)
	}
	for _, gate := range a.nodeStopGates() {
		if gate == nil {
			continue
		}
		if err := deployment.AllowNodeStop(ctx, gate, node, actor, deployment.NodeStopRequest{
			Force: force, Purpose: purpose, Administrator: administrator,
		}); err != nil {
			return err
		}
	}
	return nil
}

func writeProviderStopErr(w http.ResponseWriter, err error) {
	var product *messages.ProductError
	if errors.As(err, &product) {
		writeErr(w, http.StatusConflict, err)
		return
	}
	writeErr(w, http.StatusInternalServerError, err)
}
