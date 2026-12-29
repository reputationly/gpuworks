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

// NodeLifecycleObserver is implemented by a server extension that follows
// GPUWorks node lifecycle actions. Scheduling changes and successful node
// removals are reported after the core transition; the observer never blocks
// those actions and is responsible for recording its own state. It runs on
// the request path and must not wait for remote systems.
type NodeLifecycleObserver interface {
	NodeSchedulingChanged(ctx context.Context, node *store.Node, actor string)
	NodeDeleted(ctx context.Context, nodeUUID, actor string)
}
