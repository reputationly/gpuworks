package mooncake

import (
	"context"
	"errors"
	"io"
	"log/slog"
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
		health: map[string]poolHealth{}, actors: map[string]string{}, mounted: true,
	}
	return m, st
}

func testNode(uuid, address string, scheduling store.NodeScheduling) *store.Node {
	return &store.Node{
		ID: 7, UUID: uuid, Name: uuid, Hostname: uuid + ".example", LastRemoteAddr: address + ":4433",
		Scheduling: scheduling,
	}
}

// nodeFactsOf builds the extension host's node facts from the same node
// pointers the test mutates. Scheduling changes therefore reach the
// controller through the durable node state, not through the hook.
func nodeFactsOf(nodes ...*store.Node) func(context.Context) ([]nodeInfo, error) {
	return func(context.Context) ([]nodeInfo, error) {
		out := make([]nodeInfo, 0, len(nodes))
		for _, node := range nodes {
			out = append(out, nodeInfoFromNode(node))
		}
		return out, nil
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

func reconcileNow(t *testing.T, m *Module) {
	t.Helper()
	m.reconcileAll(context.Background())
}

func TestDrainLifecycleAndNodeStopGate(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 8<<30, 2<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeSchedulable)
	m.nodeFacts = nodeFactsOf(node)

	// A node with Mooncake segments may not be removed while it is still
	// schedulable: the operator must opt into maintenance first.
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainRequired)
	if f.segmentStatus("seg-a") != segmentOK || len(f.jobIDs()) != 0 {
		t.Fatalf("the refused object was touched: status=%q jobs=%v", f.segmentStatus("seg-a"), f.jobIDs())
	}

	node.Scheduling = store.NodeDraining
	m.NodeSchedulingChanged(ctx, node, "admin")
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainPending)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.Phase != phaseDraining {
		t.Fatalf("maintenance task = %+v", tsk)
	}
	if f.segmentStatus("seg-a") != segmentOK || len(f.jobIDs()) != 0 {
		t.Fatal("the scheduling hook performed network work instead of leaving it to the controller")
	}

	reconcileNow(t, m)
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
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDrained || tsk.JobID != "" || tsk.JobState != jobSuccess {
		t.Fatalf("task after job success = %+v", tsk)
	}
	if got := f.segmentStatus("seg-a"); got != segmentDrained {
		t.Fatalf("segment status after drain = %q", got)
	}
	if err := m.AllowNodeStop(ctx, node, "admin"); err != nil {
		t.Fatalf("gate after a succeeded drain = %v", err)
	}

	// Making the node schedulable cannot turn DRAINED back into OK. It waits
	// for the client to unmount/remount and never loops on PUT OK.
	node.Scheduling = store.NodeSchedulable
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.Phase != phaseAwaitingRemount {
		t.Fatalf("restore task = %+v", tsk)
	}
	if got := f.segmentStatus("seg-a"); got != segmentDrained {
		t.Fatalf("segment status while awaiting remount = %q, want DRAINED", got)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainRequired)

	f.remountSegment("seg-a")
	reconcileNow(t, m)
	if got := f.segmentStatus("seg-a"); got != segmentOK {
		t.Fatalf("segment status after remount = %q, want OK", got)
	}
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("maintenance task was not removed after remount: %+v", tsk)
	}
}

func TestCordonDoesNotTouchingMooncake(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 1<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeCordoned)
	m.nodeFacts = nodeFactsOf(node)
	m.NodeSchedulingChanged(context.Background(), node, "admin")
	reconcileNow(t, m)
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
	m.nodeFacts = nodeFactsOf(node)
	ctx := context.Background()
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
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
	m.nodeFacts = nodeFactsOf(node)
	ctx := context.Background()
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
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
	m.nodeFacts = nodeFactsOf(node)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
	first := f.latestJob()
	if first == nil {
		t.Fatal("no first drain job")
	}
	f.setJobState(first.id, jobSuccess, "")
	reconcileNow(t, m)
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
	reconcileNow(t, m)
	if got := f.segmentStatus("seg-a"); got != segmentDraining {
		t.Fatalf("segment status after reapply = %q", got)
	}
	second := f.latestJob()
	if second == nil || second.id == first.id {
		t.Fatalf("no new drain job after reset: first=%+v second=%+v", first, second)
	}
	f.setJobState(second.id, jobSuccess, "")
	reconcileNow(t, m)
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
	m.nodeFacts = nodeFactsOf(node)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
	first := f.latestJob()
	if first == nil {
		t.Fatal("no first drain job")
	}
	f.setJobState(first.id, jobFailed, "not enough target capacity")
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseFailed || tsk.JobID != "" || tsk.LastError == "" {
		t.Fatalf("failed task = %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainFailed)

	retried, tasks, err := m.retryNode(ctx, node.UUID, "admin")
	if err != nil || retried != 1 || len(tasks) != 1 || tasks[0].Phase != phaseDraining {
		t.Fatalf("retry = (%d, %+v, %v)", retried, tasks, err)
	}
	reconcileNow(t, m)
	second := f.latestJob()
	if second == nil || second.id == first.id {
		t.Fatalf("retry did not create a new job: first=%+v second=%+v", first, second)
	}
	f.setJobState(second.id, jobSuccess, "")
	reconcileNow(t, m)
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
	m.nodeFacts = nodeFactsOf(node)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
	first := f.latestJob()
	f.setJobState(first.id, jobSuccess, "")
	reconcileNow(t, m)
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
	reconcileNow(t, m)
	job := f.latestJob()
	if job == nil || job.id == first.id || len(job.segments) != 1 || job.segments[0] != "seg-b" {
		t.Fatalf("new job does not cover only the new segment: %+v", job)
	}
	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m)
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
	m.nodeFacts = nodeFactsOf(node)
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
	job := f.latestJob()
	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m)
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
