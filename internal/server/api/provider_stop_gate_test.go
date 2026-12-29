package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gpuworks.ai/gpuworks/internal/server/auth"
	"gpuworks.ai/gpuworks/internal/server/bus"
	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/provider"
	"gpuworks.ai/gpuworks/internal/server/store"
	"gpuworks.ai/gpuworks/internal/testenv/memdb"
)

type recordingStopGate struct {
	err        error
	calls      int
	lastNodeID string
}

func (g *recordingStopGate) Name() string     { return "recording-stop-gate" }
func (g *recordingStopGate) Routes(m Mounter) {}
func (g *recordingStopGate) AllowNodeStop(_ context.Context, node *store.Node, _ string) error {
	g.calls++
	if node != nil {
		g.lastNodeID = node.UUID
	}
	return g.err
}

func TestProviderPowerAndReleaseRunLinkedNodeStopGates(t *testing.T) {
	provider.Register(apiProviderTestDriver{})
	st, err := store.Open(memdb.DSN(t, "api_provider_stop_gate_test"), bus.New())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	box, err := auth.NewSecretbox("api-provider-stop-gate-test")
	if err != nil {
		t.Fatal(err)
	}
	svc := provider.NewService(st, box)
	p, err := svc.Add(context.Background(), "api-test-provider", "api-test", provider.Credentials{APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	node, _, err := st.CreateNodePending("mooncake-node")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertProviderInstance(&store.ProviderInstance{ProviderID: p.ID, ExternalID: "ext-1", NodeID: node.ID}); err != nil {
		t.Fatal(err)
	}
	gate := &recordingStopGate{err: messages.NewProductError(messages.ErrorMooncakeDrainRequired, "drain first", nil)}
	h := apiHandlers{d: Deps{
		Store: st, Providers: svc,
		Extensions: ExtensionDeps{Extensions: []Extension{gate}},
	}}

	powerReq := httptest.NewRequest(http.MethodPost, "/api/v1/providers/1/instances/ext-1/power", bytes.NewReader([]byte(`{"action":"off"}`)))
	powerReq = powerReq.WithContext(chiRouteContext(powerReq.Context(), map[string]string{
		"id": fmt.Sprint(p.ID), "externalID": "ext-1",
	}))
	powerRec := httptest.NewRecorder()
	h.powerProviderInstance(powerRec, powerReq)
	if powerRec.Code != http.StatusConflict || !strings.Contains(powerRec.Body.String(), messages.ErrorMooncakeDrainRequired) {
		t.Fatalf("power off = %d %s, want the gate refusal", powerRec.Code, powerRec.Body.String())
	}
	if gate.calls != 1 || gate.lastNodeID != node.UUID {
		t.Fatalf("power-off gate = calls %d node %q, want the linked node %q", gate.calls, gate.lastNodeID, node.UUID)
	}

	deleteReq := httptest.NewRequest(http.MethodDelete, "/api/v1/providers/1/instances/ext-1", nil)
	deleteReq = deleteReq.WithContext(chiRouteContext(deleteReq.Context(), map[string]string{
		"id": fmt.Sprint(p.ID), "externalID": "ext-1",
	}))
	deleteRec := httptest.NewRecorder()
	h.deleteProviderInstance(deleteRec, deleteReq)
	if deleteRec.Code != http.StatusConflict || !strings.Contains(deleteRec.Body.String(), messages.ErrorMooncakeDrainRequired) {
		t.Fatalf("release = %d %s, want the gate refusal", deleteRec.Code, deleteRec.Body.String())
	}
	if gate.calls != 2 {
		t.Fatalf("release gate calls = %d, want 2 total", gate.calls)
	}
	stillThere, err := st.ProviderInstanceByExternalID(p.ID, "ext-1")
	if err != nil || stillThere == nil {
		t.Fatalf("provider instance was released despite the gate refusal: %+v, %v", stillThere, err)
	}
}
