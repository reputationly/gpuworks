package deployment

import (
	"context"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// NodeStopGate is implemented by a server extension that must approve a node
// stop before NodeDeleter reserves the node and uninstalls its agent. It runs
// for normal and force removal; force only skips the SSH uninstall. A returned
// ProductError is sent to the caller as a conflict with its code and params.
type NodeStopGate interface {
	AllowNodeStop(ctx context.Context, node *store.Node, actor string) error
}

// NodeStopPurpose names why a node is being stopped. A gate may treat a
// deliberate maintenance action differently from an operator's node deletion.
type NodeStopPurpose string

const (
	NodeStopDelete           NodeStopPurpose = "delete"
	NodeStopProviderPowerOff NodeStopPurpose = "provider_power_off"
	NodeStopProviderRelease  NodeStopPurpose = "provider_release"
)

// NodeStopRequest is the context a gate needs to decide whether an explicit
// force bypass applies. Administrator is true only for a platform
// administrator's own request; an ordinary force deletion does not silently
// become an administrator override.
type NodeStopRequest struct {
	Force         bool
	Purpose       NodeStopPurpose
	Administrator bool
}

// NodeStopGateWithRequest is optionally implemented by a NodeStopGate that
// needs the full stop request. Gates that only refuse on their own state can
// keep implementing NodeStopGate alone.
type NodeStopGateWithRequest interface {
	NodeStopGate
	AllowNodeStopRequest(ctx context.Context, node *store.Node, actor string, req NodeStopRequest) error
}

// AllowNodeStop runs one gate with req when it understands NodeStopRequest.
func AllowNodeStop(ctx context.Context, gate NodeStopGate, node *store.Node, actor string, req NodeStopRequest) error {
	if policy, ok := gate.(NodeStopGateWithRequest); ok {
		return policy.AllowNodeStopRequest(ctx, node, actor, req)
	}
	return gate.AllowNodeStop(ctx, node, actor)
}

// NodeLifecycleObserver is implemented by a server extension that follows
// GPUWorks node lifecycle actions. Scheduling changes and successful node
// removals are reported after the core transition; the observer never blocks
// those actions and is responsible for recording its own state. It runs on
// the request path and must not wait for remote systems.
type NodeLifecycleObserver interface {
	NodeSchedulingChanged(ctx context.Context, node *store.Node, actor string)
	NodeDeleted(ctx context.Context, nodeUUID, actor string)
}
