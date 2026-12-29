package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/provision"
	"gpuworks.ai/gpuworks/internal/server/store"
)

// lifecycleExtension is a compiled extension with a mooncake-like stop gate
// and lifecycle observer. It is only used to verify the API's generic hooks.
type lifecycleExtension struct {
	gateCalls  []string
	deleted    []string
	scheduling []string
	gate       func(context.Context, *store.Node, string) error
}

func (e *lifecycleExtension) Name() string   { return "lifecycle" }
func (e *lifecycleExtension) Routes(Mounter) {}

func (e *lifecycleExtension) AllowNodeStop(ctx context.Context, node *store.Node, actor string) error {
	e.gateCalls = append(e.gateCalls, node.UUID)
	if e.gate != nil {
		return e.gate(ctx, node, actor)
	}
	return nil
}

func (e *lifecycleExtension) NodeSchedulingChanged(_ context.Context, node *store.Node, _ string) {
	e.scheduling = append(e.scheduling, string(node.Scheduling))
}

func (e *lifecycleExtension) NodeDeleted(_ context.Context, nodeUUID, _ string) {
	e.deleted = append(e.deleted, nodeUUID)
}

func TestNodeSchedulingNotifiesLifecycleObserver(t *testing.T) {
	h, _, _ := schedulingFixture(t)
	ext := &lifecycleExtension{}
	h.d.Extensions.Extensions = []Extension{ext}
	for _, state := range []string{"draining", "cordoned", "schedulable"} {
		status, body := callNode(t, h.setNodeScheduling, http.MethodPut, "drain-a", "/scheduling", `{"scheduling":"`+state+`"}`)
		if status != http.StatusOK {
			t.Fatalf("%s = %d %s", state, status, body)
		}
	}
	if got := strings.Join(ext.scheduling, ","); got != "draining,cordoned," {
		t.Fatalf("observed scheduling states = %q", got)
	}
	// A rejected request did not change scheduling, so it is not reported.
	if status, _ := callNode(t, h.setNodeScheduling, http.MethodPut, "drain-a", "/scheduling", `{"scheduling":"paused"}`); status != http.StatusBadRequest {
		t.Fatalf("invalid scheduling status = %d", status)
	}
	if len(ext.scheduling) != 3 {
		t.Fatalf("a rejected scheduling change was reported: %v", ext.scheduling)
	}
}

func TestNodeDeleteRunsExtensionStopGateAndObserver(t *testing.T) {
	st, node := nodeDeleteFixture(t)
	ext := &lifecycleExtension{
		gate: func(context.Context, *store.Node, string) error {
			return messages.NewProductError(messages.ErrorMooncakeDrainPending, "Mooncake is still draining", nil)
		},
	}
	h := apiHandlers{d: Deps{
		Store: st, Extensions: ExtensionDeps{Extensions: []Extension{ext}},
		NodeInstaller: nodeUninstallerStub{uninstall: func(context.Context, provision.SSHProbeRequest) error {
			t.Fatal("uninstall ran before the stop gate approved it")
			return nil
		}},
	}}
	rec := deleteNodeRequest(&h, node.UUID, "")
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"code":"MOONCAKE_DRAIN_PENDING"`) {
		t.Fatalf("normal deletion = %d %s", rec.Code, rec.Body.String())
	}
	if _, err := st.NodeByUUID(node.UUID); err != nil {
		t.Fatalf("node was removed despite the gate refusal: %v", err)
	}
	if len(ext.gateCalls) != 1 || len(ext.deleted) != 0 {
		t.Fatalf("gate calls=%v deleted=%v", ext.gateCalls, ext.deleted)
	}

	// force only skips the SSH uninstall: the extension gate still runs.
	rec = deleteNodeRequest(&h, node.UUID, "?force=true")
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"code":"MOONCAKE_DRAIN_PENDING"`) {
		t.Fatalf("force deletion = %d %s", rec.Code, rec.Body.String())
	}
	if len(ext.gateCalls) != 2 || len(ext.deleted) != 0 {
		t.Fatalf("force gate calls=%v deleted=%v", ext.gateCalls, ext.deleted)
	}
	if _, err := st.NodeByUUID(node.UUID); err != nil {
		t.Fatalf("node was removed by a refused force deletion: %v", err)
	}

	// Once the gate approves, the observer hears about the successful removal.
	ext.gate = nil
	h.d.NodeInstaller = nodeUninstallerStub{uninstall: func(context.Context, provision.SSHProbeRequest) error { return nil }}
	rec = deleteNodeRequest(&h, node.UUID, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("approved deletion = %d %s", rec.Code, rec.Body.String())
	}
	if got := strings.Join(ext.deleted, ","); got != node.UUID {
		t.Fatalf("deleted observer calls = %q, want %q", got, node.UUID)
	}
}
