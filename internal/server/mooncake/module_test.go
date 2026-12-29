package mooncake

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"gpuworks.ai/gpuworks/internal/server/bus"
	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/store"
	"gpuworks.ai/gpuworks/internal/testenv/memdb"
)

func newTestModule(t *testing.T, masterURL string, mutate func(*Config)) (*Module, *store.Store) {
	t.Helper()
	cfg := Config{
		Mode: ModeEnforce,
		Pools: []PoolConfig{{
			Name: "primary", MasterURL: masterURL, Timeout: "2s", DrainTimeout: "10m",
		}},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	compiled, err := compileConfig(cfg)
	if err != nil {
		t.Fatalf("compile config: %v", err)
	}
	st, err := store.OpenWith(memdb.DSN(t, ""), bus.New(), store.OpenOptions{Extensions: []store.MigrationSet{Migrations()}})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	tables, err := st.ExtensionTables(moduleName)
	if err != nil {
		t.Fatalf("extension tables: %v", err)
	}
	m := &Module{
		log: slog.New(slog.NewTextHandler(io.Discard, nil)), repo: newRepository(tables), cfg: compiled,
		kick: make(chan struct{}, 1), now: func() time.Time { return time.Now().UTC() },
		health: map[string]poolHealth{}, mounted: true,
	}
	return m, st
}

func testNode(uuid, address string, scheduling store.NodeScheduling) *store.Node {
	return &store.Node{
		ID: 7, UUID: uuid, Name: uuid, Hostname: uuid + ".example", LastRemoteAddr: address + ":4433",
		Scheduling: scheduling,
	}
}

func codeOf(err error) string {
	var product *messages.ProductError
	if errors.As(err, &product) {
		return product.Code()
	}
	return ""
}

func requireCode(t *testing.T, err error, want string) {
	t.Helper()
	if got := codeOf(err); got != want {
		t.Fatalf("error code = %q (%v), want %q", got, err, want)
	}
}

func taskFor(t *testing.T, m *Module, nodeUUID, pool string) *task {
	t.Helper()
	tasks, err := m.repo.listTasks()
	if err != nil {
		t.Fatalf("list tasks: %v", err)
	}
	for _, tsk := range tasks {
		if tsk.NodeUUID == nodeUUID && tsk.PoolName == pool {
			copy := tsk
			return &copy
		}
	}
	return nil
}

func reconcileNow(t *testing.T, m *Module, nodeUUID string) {
	t.Helper()
	if err := m.reconcileTask(context.Background(), nodeUUID, "primary"); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

func TestDrainLifecycleAndNodeStopGate(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 8<<30, 2<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeSchedulable)

	// A node with Mooncake segments may not be removed while it is still
	// schedulable: the operator must opt into maintenance first.
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainRequired)
	if f.segmentStatus("seg-a") != segmentOK || len(f.jobIDs()) != 0 {
		t.Fatalf("the refused object was touched: status=%q jobs=%v", f.segmentStatus("seg-a"), f.jobIDs())
	}

	node.Scheduling = store.NodeDraining
	m.NodeSchedulingChanged(ctx, node, "admin")
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.Phase != phaseDraining {
		t.Fatalf("maintenance task = %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainPending)
	if f.segmentStatus("seg-a") != segmentOK {
		t.Fatal("the hook performed network work instead of leaving it to the controller")
	}

	reconcileNow(t, m, node.UUID)
	if got := f.segmentStatus("seg-a"); got != segmentDraining {
		t.Fatalf("segment status = %q, want DRAINING", got)
	}
	job := f.latestJob()
	if job == nil || len(job.segments) != 1 || job.segments[0] != "seg-a" {
		t.Fatalf("drain job = %+v", job)
	}
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.JobID != job.id || tsk.Phase != phaseDraining {
		t.Fatalf("task while job active = %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainPending)

	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m, node.UUID)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDrained || tsk.JobID != "" || tsk.JobState != jobSuccess {
		t.Fatalf("task after job success = %+v", tsk)
	}
	if got := f.segmentStatus("seg-a"); got != segmentDraining {
		t.Fatalf("segment status after drain = %q", got)
	}
	if err := m.AllowNodeStop(ctx, node, "admin"); err != nil {
		t.Fatalf("gate after a succeeded drain = %v", err)
	}

	// Making the node schedulable starts restoration, not an immediate
	// silent acceptance of a still-draining segment.
	node.Scheduling = store.NodeSchedulable
	m.NodeSchedulingChanged(ctx, node, "admin")
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.Phase != phaseRestoring {
		t.Fatalf("restore task = %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainRequired)
	reconcileNow(t, m, node.UUID)
	if got := f.segmentStatus("seg-a"); got != segmentOK {
		t.Fatalf("segment status after restore = %q, want OK", got)
	}
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("maintenance task was not removed after restore: %+v", tsk)
	}
}

func TestCordonDoesNotTouchingMooncake(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 1<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeCordoned)
	m.NodeSchedulingChanged(context.Background(), node, "admin")
	tasks, err := m.repo.listTasks()
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 0 || f.segmentStatus("seg-a") != segmentOK || len(f.jobIDs()) != 0 {
		t.Fatalf("cordon touched Mooncake: tasks=%+v status=%q jobs=%v", tasks, f.segmentStatus("seg-a"), f.jobIDs())
	}
}

func TestProtectedNodeIsNeverDrainedOrRemoved(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 1<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].ProtectedNodes = []string{"node-a"}
	})
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	ctx := context.Background()
	m.NodeSchedulingChanged(ctx, node, "admin")
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("a protected node got a maintenance task: %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeNodeProtected)
	if f.segmentStatus("seg-a") != segmentOK {
		t.Fatal("a protected node's segment was changed")
	}
}

func TestMasterHostIsProtectedAutomatically(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "127.0.0.1:50052", 1<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-master", "127.0.0.1", store.NodeDraining)
	ctx := context.Background()
	m.NodeSchedulingChanged(ctx, node, "admin")
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("the master host got a maintenance task: %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeNodeProtected)
	if f.segmentStatus("seg-a") != segmentOK {
		t.Fatal("the master host's segment was changed")
	}
}

func TestMasterRestartReopensDrainAndGate(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m, node.UUID)
	first := f.latestJob()
	if first == nil {
		t.Fatal("no first drain job")
	}
	f.setJobState(first.id, jobSuccess, "")
	reconcileNow(t, m, node.UUID)
	if err := m.AllowNodeStop(ctx, node, "admin"); err != nil {
		t.Fatalf("gate after first drain: %v", err)
	}

	// The status endpoint is not HA-logged. Simulate the master losing
	// DRAINING and the gate must verify and reopen rather than trust the old
	// job success forever.
	f.setSegmentStatus("seg-a", segmentOK)
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainPending)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDraining || tsk.JobID != "" {
		t.Fatalf("task after observed reset = %+v", tsk)
	}
	reconcileNow(t, m, node.UUID)
	if got := f.segmentStatus("seg-a"); got != segmentDraining {
		t.Fatalf("segment status after reapply = %q", got)
	}
	second := f.latestJob()
	if second == nil || second.id == first.id {
		t.Fatalf("no new drain job after reset: first=%+v second=%+v", first, second)
	}
	f.setJobState(second.id, jobSuccess, "")
	reconcileNow(t, m, node.UUID)
	if err := m.AllowNodeStop(ctx, node, "admin"); err != nil {
		t.Fatalf("gate after second drain: %v", err)
	}
}

func TestFailedDrainBlocksUntilRetried(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m, node.UUID)
	first := f.latestJob()
	if first == nil {
		t.Fatal("no first drain job")
	}
	f.setJobState(first.id, jobFailed, "not enough target capacity")
	reconcileNow(t, m, node.UUID)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseFailed || tsk.JobID != "" || tsk.LastError == "" {
		t.Fatalf("failed task = %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainFailed)

	retried, tasks, err := m.retryNode(ctx, node.UUID, "admin")
	if err != nil || retried != 1 || len(tasks) != 1 || tasks[0].Phase != phaseDraining {
		t.Fatalf("retry = (%d, %+v, %v)", retried, tasks, err)
	}
	reconcileNow(t, m, node.UUID)
	second := f.latestJob()
	if second == nil || second.id == first.id {
		t.Fatalf("retry did not create a new job: first=%+v second=%+v", first, second)
	}
	f.setJobState(second.id, jobSuccess, "")
	reconcileNow(t, m, node.UUID)
	if err := m.AllowNodeStop(ctx, node, "admin"); err != nil {
		t.Fatalf("gate after retry succeeded: %v", err)
	}
}

func TestNewlyMappedSegmentReopensGate(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m, node.UUID)
	first := f.latestJob()
	f.setJobState(first.id, jobSuccess, "")
	reconcileNow(t, m, node.UUID)
	if err := m.AllowNodeStop(ctx, node, "admin"); err != nil {
		t.Fatalf("gate after first drain: %v", err)
	}

	// A segment remounted with a new name must be covered before removal.
	f.addSegment("seg-b", "192.0.2.10:50053", 4<<30, 0)
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainPending)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDraining {
		t.Fatalf("task after new segment = %+v", tsk)
	}
	reconcileNow(t, m, node.UUID)
	job := f.latestJob()
	if job == nil || !nameInList("seg-b", job.segments) {
		t.Fatalf("new job does not cover the new segment: %+v", job)
	}
	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m, node.UUID)
	if err := m.AllowNodeStop(ctx, node, "admin"); err != nil {
		t.Fatalf("gate after the new segment was drained: %v", err)
	}
}

func TestMasterUnavailableFailsClosed(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m, node.UUID)
	job := f.latestJob()
	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m, node.UUID)
	f.setDown(true)
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeMasterUnavailable)
}

func TestMigrationsCreateAndReopen(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "mooncake.db")
	open := func() *store.Store {
		st, err := store.OpenWith(dsn, bus.New(), store.OpenOptions{Extensions: []store.MigrationSet{Migrations()}})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		return st
	}
	st := open()
	if version, err := st.NamespaceVersion(moduleName); err != nil || version != 1 {
		t.Fatalf("namespace version = %d, %v", version, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st = open()
	t.Cleanup(func() { _ = st.Close() })
	if version, err := st.NamespaceVersion(moduleName); err != nil || version != 1 {
		t.Fatalf("namespace version after reopen = %d, %v", version, err)
	}
	tables, err := st.ExtensionTables(moduleName)
	if err != nil {
		t.Fatal(err)
	}
	repo := newRepository(tables)
	if tasks, err := repo.listTasks(); err != nil || len(tasks) != 0 {
		t.Fatalf("tasks after reopen = %v, %v", tasks, err)
	}
	if events, err := repo.events("", 10); err != nil || len(events) != 0 {
		t.Fatalf("events after reopen = %v, %v", events, err)
	}
}

func statusOf(t *testing.T, m *Module, query string) statusResponse {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/x/mooncake/status"+query, nil)
	rec := httptest.NewRecorder()
	m.statusRoute().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status route = %d: %s", rec.Code, rec.Body.String())
	}
	var out statusResponse
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestInventoryTotalsAndNodeLocalGroups(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 8<<30, 2<<30)
	f.addSegment("seg-b", "192.0.2.10:50053", 4<<30, 1<<30)
	f.addSegment("seg-unmanaged", "198.51.100.20:50052", 2<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{
			ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10", Hostname: "node-a.example",
		}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if len(got.Pools) != 1 {
		t.Fatalf("pools = %+v", got.Pools)
	}
	pool := got.Pools[0]
	if !pool.Reachable || pool.SegmentCount != 3 || pool.MappedSegments != 2 || pool.UnmappedSegments != 1 ||
		pool.CapacityBytes != 14<<30 || pool.UsedBytes != 4<<30 || pool.FreeBytes != 10<<30 {
		t.Fatalf("pool totals = %+v", pool)
	}
	if got.InventoryRefreshedAt == nil || got.InventoryRefreshedAt.IsZero() {
		t.Fatal("inventory refresh time is missing")
	}
	if len(got.Inventory) != 2 {
		t.Fatalf("inventory groups = %+v", got.Inventory)
	}
	managed, unmanaged := got.Inventory[0], got.Inventory[1]
	if !managed.Managed || managed.NodeUUID != "node-a" || managed.SegmentCount != 2 ||
		managed.CapacityBytes != 12<<30 || managed.UsedBytes != 3<<30 {
		t.Fatalf("managed group = %+v", managed)
	}
	if unmanaged.Managed || unmanaged.Label != "198.51.100.20" || unmanaged.SegmentCount != 1 ||
		unmanaged.CapacityBytes != 2<<30 || unmanaged.UsedBytes != 1<<30 {
		t.Fatalf("unmanaged group = %+v", unmanaged)
	}

	filtered := statusOf(t, m, "?node=node-a")
	if len(filtered.Inventory) != 1 || filtered.Inventory[0].NodeUUID != "node-a" {
		t.Fatalf("filtered inventory = %+v", filtered.Inventory)
	}
	if filtered.NodeProtected == nil || *filtered.NodeProtected {
		t.Fatalf("node_protected = %v", filtered.NodeProtected)
	}
}

func TestInventoryUsesStaticNodeMappingFirst(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-static", "198.51.100.77:50052", 3<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{{Node: "node-b", Segments: []string{"seg-static"}}}
	})
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{
			ID: 2, UUID: "node-b", Name: "node-b", Address: "192.0.2.11", Hostname: "node-b.example",
		}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if len(got.Inventory) != 1 || got.Inventory[0].NodeUUID != "node-b" || got.Inventory[0].CapacityBytes != 3<<30 {
		t.Fatalf("static inventory groups = %+v", got.Inventory)
	}
	if got.Pools[0].UnmappedSegments != 0 {
		t.Fatalf("static mapping still counted as unmanaged: %+v", got.Pools[0])
	}
}
