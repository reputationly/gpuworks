package deployment

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/store"
)

type stopGateFunc func(context.Context, *store.Node, string) error

func (f stopGateFunc) AllowNodeStop(ctx context.Context, node *store.Node, actor string) error {
	return f(ctx, node, actor)
}

type stopGateRequestFunc func(context.Context, *store.Node, string, NodeStopRequest) error

func (f stopGateRequestFunc) AllowNodeStop(ctx context.Context, node *store.Node, actor string) error {
	return f(ctx, node, actor, NodeStopRequest{})
}

func (f stopGateRequestFunc) AllowNodeStopRequest(ctx context.Context, node *store.Node, actor string, req NodeStopRequest) error {
	return f(ctx, node, actor, req)
}

func TestNodeStopGateReceivesForcePurposeAndAdministrator(t *testing.T) {
	f := newNodeDeleteFake()
	var got NodeStopRequest
	how := NodeDeletion{
		Force: true,
		By:    store.Deleter{PlatformAdministrator: true},
		Audit: store.Audit{ActorName: "admin"},
		StopGates: []NodeStopGate{stopGateRequestFunc(func(_ context.Context, _ *store.Node, _ string, req NodeStopRequest) error {
			got = req
			return nil
		})},
	}
	if err := f.deleteNode(t, how); err != nil {
		t.Fatal(err)
	}
	if !got.Force || got.Purpose != NodeStopDelete || !got.Administrator {
		t.Fatalf("gate request = %+v, want force delete requested by a platform administrator", got)
	}
}

func TestNodeStopGateRunsBeforeReservationAndUninstall(t *testing.T) {
	f := newNodeDeleteFake()
	gateErr := messages.NewProductError("MOONCAKE_TEST_REFUSED", "Mooncake says wait", map[string]any{"phase": "draining"})
	var gateCalls []string
	how := NodeDeletion{
		Audit: store.Audit{ActorName: "alice"},
		StopGates: []NodeStopGate{stopGateFunc(func(_ context.Context, node *store.Node, actor string) error {
			gateCalls = append(gateCalls, node.UUID+"/"+actor)
			f.calls = append(f.calls, "gate "+actor)
			return gateErr
		})},
	}
	err := f.deleteNode(t, how)
	wantNodeRefusal(t, err, KindConflict, "MOONCAKE_TEST_REFUSED", "Mooncake says wait", map[string]any{"phase": "draining"})
	if !slices.Equal(gateCalls, []string{"node-4/alice"}) {
		t.Fatalf("gate calls = %v", gateCalls)
	}
	f.wantCalls(t, append(slices.Clone(nodePreviewSteps), "gate alice")...)
	if f.reserved || f.gone {
		t.Fatalf("refused deletion reserved=%v gone=%v", f.reserved, f.gone)
	}
}

func TestNodeStopGateRunsForForceRemoval(t *testing.T) {
	f := newNodeDeleteFake()
	how := NodeDeletion{
		Force: true,
		StopGates: []NodeStopGate{stopGateFunc(func(_ context.Context, node *store.Node, _ string) error {
			f.calls = append(f.calls, "gate for "+node.UUID)
			return messages.NewProductError("MOONCAKE_TEST_REFUSED", "Mooncake says wait", nil)
		})},
	}
	err := f.deleteNode(t, how)
	wantNodeRefusal(t, err, KindConflict, "MOONCAKE_TEST_REFUSED", "Mooncake says wait", nil)
	f.wantCalls(t, "node", "gate for node-4")
	if f.reserved || f.gone {
		t.Fatalf("refused force deletion reserved=%v gone=%v", f.reserved, f.gone)
	}
}

func TestNodeStopGateSuccessOrder(t *testing.T) {
	f := newNodeDeleteFake()
	how := NodeDeletion{
		Audit: store.Audit{ActorName: "bob"},
		StopGates: []NodeStopGate{stopGateFunc(func(_ context.Context, _ *store.Node, actor string) error {
			f.calls = append(f.calls, "gate "+actor)
			return nil
		})},
	}
	if err := f.deleteNode(t, how); err != nil {
		t.Fatal(err)
	}
	f.wantCalls(t, slices.Concat(nodePreviewSteps, []string{"gate bob"}, nodeUninstallSteps,
		[]string{"delete node-4", "unreserve"})...)
}

func TestNodeStopGateErrorIsKept(t *testing.T) {
	f := newNodeDeleteFake()
	sentinel := errors.New("gate sentinel")
	how := NodeDeletion{StopGates: []NodeStopGate{stopGateFunc(func(context.Context, *store.Node, string) error {
		return fmt.Errorf("gate failed: %w", sentinel)
	})}}
	err := f.deleteNode(t, how)
	if KindOf(err) != KindConflict || !errors.Is(err, sentinel) {
		t.Fatalf("err = %v (kind %d), want conflict wrapping the gate error", err, KindOf(err))
	}
}
