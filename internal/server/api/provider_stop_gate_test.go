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
	"gpuworks.ai/gpuworks/internal/server/deployment"
	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/provider"
	"gpuworks.ai/gpuworks/internal/server/store"
	"gpuworks.ai/gpuworks/internal/testenv/memdb"
)

type recordingStopGate struct {
	err         error
	calls       int
	lastNodeID  string
	lastRequest deployment.NodeStopRequest
}

func (g *recordingStopGate) Name() string     { return "recording-stop-gate" }
func (g *recordingStopGate) Routes(m Mounter) {}
func (g *recordingStopGate) record(node *store.Node, req deployment.NodeStopRequest) error {
	g.calls++
	if node != nil {
		g.lastNodeID = node.UUID
	}
	g.lastRequest = req
	return g.err
}

func (g *recordingStopGate) AllowNodeStop(_ context.Context, node *store.Node, _ string) error {
	return g.record(node, deployment.NodeStopRequest{})
}

func (g *recordingStopGate) AllowNodeStopRequest(_ context.Context, node *store.Node, _ string, req deployment.NodeStopRequest) error {
	return g.record(node, req)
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

func TestProviderStopForwardsExplicitForceAndAdministrator(t *testing.T) {
	provider.Register(apiProviderTestDriver{})
	st, err := store.Open(memdb.DSN(t, "api_provider_force_stop_test"), bus.New())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	box, err := auth.NewSecretbox("api-provider-force-stop-test")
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
	admin := identity{claims: auth.Claims{UserID: 1, Username: "admin", Role: auth.RoleAdmin}}
	route := map[string]string{"id": fmt.Sprint(p.ID), "externalID": "ext-1"}

	release := httptest.NewRequest(http.MethodDelete, "/api/v1/providers/1/instances/ext-1?force=true", nil)
	release = release.WithContext(chiRouteContext(release.Context(), route))
	release = release.WithContext(context.WithValue(release.Context(), identityKey{}, admin))
	rec := httptest.NewRecorder()
	h.deleteProviderInstance(rec, release)
	if rec.Code != http.StatusConflict || gate.calls != 1 {
		t.Fatalf("forced release = %d, gate calls %d", rec.Code, gate.calls)
	}
	if !gate.lastRequest.Force || gate.lastRequest.Purpose != deployment.NodeStopProviderRelease || !gate.lastRequest.Administrator {
		t.Fatalf("release gate request = %+v", gate.lastRequest)
	}

	power := httptest.NewRequest(http.MethodPost, "/api/v1/providers/1/instances/ext-1/power?force=true", bytes.NewReader([]byte(`{"action":"off"}`)))
	power = power.WithContext(chiRouteContext(power.Context(), route))
	power = power.WithContext(context.WithValue(power.Context(), identityKey{}, admin))
	rec = httptest.NewRecorder()
	h.powerProviderInstance(rec, power)
	if rec.Code != http.StatusConflict || gate.calls != 2 {
		t.Fatalf("forced power off = %d, gate calls %d", rec.Code, gate.calls)
	}
	if !gate.lastRequest.Force || gate.lastRequest.Purpose != deployment.NodeStopProviderPowerOff || !gate.lastRequest.Administrator {
		t.Fatalf("power-off gate request = %+v", gate.lastRequest)
	}

	// A member who follows the same force URL does not get the administrator
	// override; the gate still receives Force, but Administrator is false.
	member := httptest.NewRequest(http.MethodDelete, "/api/v1/providers/1/instances/ext-1?force=true", nil)
	member = member.WithContext(chiRouteContext(member.Context(), route))
	rec = httptest.NewRecorder()
	h.deleteProviderInstance(rec, member)
	if gate.calls != 3 || gate.lastRequest.Administrator {
		t.Fatalf("member force was marked administrator: %+v", gate.lastRequest)
	}
}
