package mooncake

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"gpuworks.ai/gpuworks/internal/server/app"
	"gpuworks.ai/gpuworks/internal/testenv"
)

func testSection(t *testing.T, text string) yaml.Node {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(text), &doc); err != nil {
		t.Fatal(err)
	}
	return *doc.Content[0]
}

// TestMooncakeModuleMountsAdminAPIAndRetry exercises the module through a
// real GPUWorks server: extension migration, Init, route mounting, admin
// authentication, status/events reads and the operator retry route.
func TestMooncakeModuleMountsAdminAPIAndRetry(t *testing.T) {
	fake := newFakeMaster(t)
	fake.setDown(true) // keep the controller from draining the task we insert below
	mod := New()
	section := testSection(t, fmt.Sprintf("mode: enforce\npools:\n  - name: primary\n    master_url: %s\n    timeout: 2s\n", fake.server.URL))
	env := testenv.NewWithExtensions(t, app.Extensions{Modules: []app.Module{mod}}, map[string]yaml.Node{"mooncake": section})
	client := env.API(t)
	node, _, err := env.Store().CreateNodePending("address-facts-node")
	if err != nil {
		t.Fatal(err)
	}
	infos, err := mod.nodeInfos(context.Background())
	if err != nil {
		t.Fatalf("host node addresses: %v", err)
	}
	found := false
	for _, info := range infos {
		if info.UUID == node.UUID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("Host.NodeAddresses did not include the new node %s: %+v", node.UUID, infos)
	}

	// The module's admin-only API exists in this build, and anonymous callers
	// cannot read it.
	resp, err := http.Get(env.URL() + "/api/v1/x/mooncake/status")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("anonymous status = %d, want 401", resp.StatusCode)
	}
	resp, err = client.Get("/api/v1/x/mooncake/status")
	if err != nil {
		t.Fatal(err)
	}
	var got statusResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || got.Mode != ModeEnforce || len(got.Pools) != 1 || got.Pools[0].Name != "primary" {
		t.Fatalf("admin status = %d %+v", resp.StatusCode, got)
	}

	// Insert a failed maintenance record the way a completed-failure
	// reconciliation would leave it, then retry through the public route.
	if mod.repo == nil {
		t.Fatal("module repository is not initialized")
	}
	info := nodeInfo{ID: 7, UUID: "node-a", Name: "node-a.example", Address: "192.0.2.10", Hostname: "node-a.example"}
	tsk, _, err := mod.repo.ensureTask(info, "primary", "alice", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	tsk.Phase = phaseFailed
	tsk.LastError = "not enough target capacity"
	if err := mod.repo.saveTask(tsk, "drain_failed", tsk.LastError, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	resp, err = client.Get("/api/v1/x/mooncake/status?node=node-a")
	if err != nil {
		t.Fatal(err)
	}
	got = statusResponse{}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(got.Tasks) != 1 || got.Tasks[0].Phase != string(phaseFailed) {
		t.Fatalf("filtered status = %d %+v", resp.StatusCode, got)
	}
	resp, err = client.Get("/api/v1/x/mooncake/events?node=node-a")
	if err != nil {
		t.Fatal(err)
	}
	var events eventsResponse
	if err := json.NewDecoder(resp.Body).Decode(&events); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(events.Events) < 2 {
		t.Fatalf("events = %d %+v", resp.StatusCode, events)
	}
	resp, err = client.PostJSON("/api/v1/x/mooncake/nodes/node-a/retry", nil)
	if err != nil {
		t.Fatal(err)
	}
	var retried retryResponse
	if err := json.NewDecoder(resp.Body).Decode(&retried); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || retried.Retried != 1 || len(retried.Tasks) != 1 || retried.Tasks[0].Phase != string(phaseDraining) {
		t.Fatalf("retry = %d %+v", resp.StatusCode, retried)
	}

	// A second retry has nothing failed to act on and is refused with the
	// module's stable code.
	resp, err = client.PostJSON("/api/v1/x/mooncake/nodes/node-a/retry", nil)
	if err != nil {
		t.Fatal(err)
	}
	var refused errorView
	if err := json.NewDecoder(resp.Body).Decode(&refused); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || refused.Code != "MOONCAKE_NO_FAILED_TASK" {
		t.Fatalf("second retry = %d %+v", resp.StatusCode, refused)
	}
}
