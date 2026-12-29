package mooncake

import (
	"context"
	"strings"
	"testing"
	"time"

	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/store"
)

func TestSchedulingHookDoesNotWaitForNodeOperationLock(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	unlock := m.locks.lock(node.UUID)
	done := make(chan struct{})
	go func() {
		m.NodeSchedulingChanged(context.Background(), node, "admin")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		unlock()
		t.Fatal("scheduling hook waited for the node operation lock")
	}
	unlock()
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("the scheduling hook wrote a maintenance task before the controller pass: %+v", tsk)
	}
}

func TestTimeoutCancelFailureRetainsJobAndRetryDoesNotConflict(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].DrainTimeout = "1s"
	})
	clock := time.Date(2026, 12, 29, 1, 0, 0, 0, time.UTC)
	m.now = func() time.Time { return clock }
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	if job == nil {
		t.Fatal("no drain job")
	}
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.JobID != job.id {
		t.Fatalf("task after create = %+v", tsk)
	}

	// The job is still migrating objects; the real master rejects cancel.
	f.setJobActive(job.id, 1)
	clock = clock.Add(2 * time.Second)
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseFailed || tsk.JobID != job.id ||
		!strings.Contains(tsk.LastError, "cancel failed") {
		t.Fatalf("failed task lost the active job: %+v", tsk)
	}
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainFailed)

	retried, tasks, err := m.retryNode(ctx, node.UUID, "admin")
	if err != nil || retried != 1 || tasks[0].JobID != job.id {
		t.Fatalf("retry = (%d, %+v, %v), want the same job id", retried, tasks, err)
	}
	clock = clock.Add(500 * time.Millisecond)
	reconcileNow(t, m)
	if len(f.jobIDs()) != 1 {
		t.Fatalf("retry created a second job while the first was active: %v", f.jobIDs())
	}
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.JobID != job.id || tsk.Phase != phaseDraining {
		t.Fatalf("retry did not get a fresh timeout window: %+v", tsk)
	}
	clock = clock.Add(time.Second)
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.JobID != job.id || tsk.Phase != phaseFailed {
		t.Fatalf("task after the fresh timeout window while cancel still refused = %+v", tsk)
	}

	// Let the in-flight moves finish, retry once to cancel the timed-out job,
	// then retry again to start the replacement job.
	f.setJobActive(job.id, 0)
	if _, _, err := m.retryNode(ctx, node.UUID, "admin"); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(2 * time.Second)
	reconcileNow(t, m)
	tsk = taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.JobID != "" || tsk.Phase != phaseFailed || !strings.Contains(tsk.LastError, "canceled") {
		t.Fatalf("task after successful cancel = %+v", tsk)
	}
	if got := f.segmentStatus("seg-a"); got != segmentOK {
		t.Fatalf("segment after cancel = %q, want OK", got)
	}
	if _, _, err := m.retryNode(ctx, node.UUID, "admin"); err != nil {
		t.Fatal(err)
	}
	reconcileNow(t, m)
	if got := len(f.jobIDs()); got != 2 {
		t.Fatalf("jobs after replacement = %d (%v), want 2", got, f.jobIDs())
	}
	second := f.latestJob()
	if tsk := taskFor(t, m, node.UUID, "primary"); second == nil || second.id == job.id || tsk == nil || tsk.JobID != second.id {
		t.Fatalf("replacement job/task = %+v / %+v", second, tsk)
	}
}

func TestRestoreCancellationRefusesToDropActiveJob(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	ctx := context.Background()
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	if job == nil {
		t.Fatal("no drain job")
	}
	f.setJobActive(job.id, 1)
	node.Scheduling = store.NodeSchedulable
	m.NodeSchedulingChanged(ctx, node, "admin")
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseRestoring || tsk.JobID != job.id || tsk.LastError == "" {
		t.Fatalf("restore task after refused cancel = %+v", tsk)
	}
	if got := f.segmentStatus("seg-a"); got != segmentDraining {
		t.Fatalf("segment status while cancel was refused = %q", got)
	}

	f.setJobActive(job.id, 0)
	reconcileNow(t, m)
	tsk = taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.JobID != "" || tsk.Phase != phaseRestoring {
		t.Fatalf("restore task after cancel succeeded = %+v", tsk)
	}
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("task not removed after master restored OK: %+v", tsk)
	}
}

func TestReDrainDuringRestoreKeepsTheSameActiveJob(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	if job == nil {
		t.Fatal("no drain job")
	}
	f.setJobActive(job.id, 1)
	node.Scheduling = store.NodeSchedulable
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseRestoring || tsk.JobID != job.id {
		t.Fatalf("task while restore cancel is refused = %+v", tsk)
	}
	// The operator returns the node to maintenance before restoration could
	// cancel the job. The job id must survive and must not be replaced.
	node.Scheduling = store.NodeDraining
	reconcileNow(t, m)
	tsk = taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDraining || tsk.JobID != job.id {
		t.Fatalf("task after maintenance resumed = %+v", tsk)
	}
	if len(f.jobIDs()) != 1 {
		t.Fatalf("maintenance resume created a conflicting job: %v", f.jobIDs())
	}
	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.Phase != phaseDrained {
		t.Fatalf("task after the original job succeeded = %+v", tsk)
	}
}

func TestRemountWithANewSegmentNameFinishesRestore(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-old", "192.0.2.10:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m)
	node.Scheduling = store.NodeSchedulable
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.Phase != phaseAwaitingRemount {
		t.Fatalf("task before remount = %+v", tsk)
	}
	f.removeSegment("seg-old")
	f.addSegment("seg-new", "192.0.2.10:50053", 4<<30, 0)
	reconcileNow(t, m)
	if got := f.segmentStatus("seg-new"); got != segmentOK {
		t.Fatalf("new segment status = %q, want OK", got)
	}
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("restore did not finish after a new OK segment replaced the old one: %+v", tsk)
	}
}

func TestTaskErrorClearsAfterMasterRecovery(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.JobID == "" {
		t.Fatalf("task before failure = %+v", tsk)
	}
	f.setDown(true)
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.LastError == "" || tsk.JobID == "" {
		t.Fatalf("task during master outage = %+v", tsk)
	}
	f.setDown(false)
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.LastError != "" || tsk.JobID == "" {
		t.Fatalf("task after master recovery kept a stale error: %+v", tsk)
	}
}

func TestOrphanedMaintenanceRecordsAreRemovedWithoutObserver(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	if job == nil {
		t.Fatal("no drain job")
	}
	f.setJobState(job.id, jobSuccess, "")
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.Phase != phaseDrained {
		t.Fatalf("task before node disappearance = %+v", tsk)
	}
	// The platform removed the node without going through the API handler
	// (a Kubernetes/Slurm sweep does this). The next controller pass must not
	// leave its maintenance rows behind.
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) { return nil, nil }
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk != nil {
		t.Fatalf("orphaned task remained after node disappeared: %+v", tsk)
	}
}

func TestGateRefusesUnknownOwnershipAndAllowsDeclaredForeign(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-unknown", "198.51.100.20:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeSchedulable)
	m.nodeFacts = nodeFactsOf(node)
	requireCode(t, m.AllowNodeStop(context.Background(), node, "admin"), messages.ErrorMooncakeOwnershipUnknown)
	reconcileNow(t, m)
	if len(f.jobIDs()) != 0 {
		t.Fatalf("unknown segment was operated on: %v", f.jobIDs())
	}

	f2 := newFakeMaster(t)
	f2.addSegment("seg-foreign", "198.51.100.20:50052", 4<<30, 0)
	m2, _ := newTestModule(t, f2.server.URL, func(cfg *Config) {
		cfg.Pools[0].ForeignSegments = []string{"seg-foreign"}
	})
	node2 := testNode("node-b", "192.0.2.10", store.NodeSchedulable)
	m2.nodeFacts = nodeFactsOf(node2)
	if err := m2.AllowNodeStop(context.Background(), node2, "admin"); err != nil {
		t.Fatalf("declared foreign segment blocked removal: %v", err)
	}
	reconcileNow(t, m2)
	if len(f2.jobIDs()) != 0 || f2.segmentStatus("seg-foreign") != segmentOK {
		t.Fatalf("declared foreign segment was operated on: status=%q jobs=%v", f2.segmentStatus("seg-foreign"), f2.jobIDs())
	}
}

func TestStaticMappingWinsOverAddressMatch(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{{Node: "node-b", Segments: []string{"seg-a"}}}
	})
	nodeA := testNode("node-a", "192.0.2.10", store.NodeDraining)
	nodeA.ID = 1
	nodeB := testNode("node-b", "192.0.2.11", store.NodeDraining)
	nodeB.ID = 2
	m.nodeFacts = nodeFactsOf(nodeA, nodeB)
	reconcileNow(t, m)
	if tsk := taskFor(t, m, nodeA.UUID, "primary"); tsk != nil {
		t.Fatalf("node A got a task for a segment statically mapped to B: %+v", tsk)
	}
	tsk := taskFor(t, m, nodeB.UUID, "primary")
	if tsk == nil || tsk.JobID == "" {
		t.Fatalf("node B did not drain its statically mapped segment: %+v", tsk)
	}
	if got := f.segmentStatus("seg-a"); got != segmentDraining {
		t.Fatalf("segment status = %q, want DRAINING", got)
	}
	if got := len(f.jobIDs()); got != 1 {
		t.Fatalf("jobs = %v, want exactly one", f.jobIDs())
	}
	if err := m.AllowNodeStop(context.Background(), nodeA, "admin"); err != nil {
		t.Fatalf("node A was blocked by B's statically mapped segment: %v", err)
	}
}

func TestOnePoolListingPerTickIsReusedAcrossTasks(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	f.addSegment("seg-b", "192.0.2.11:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	nodeA := testNode("node-a", "192.0.2.10", store.NodeDraining)
	nodeA.ID = 1
	nodeB := testNode("node-b", "192.0.2.11", store.NodeDraining)
	nodeB.ID = 2
	m.nodeFacts = nodeFactsOf(nodeA, nodeB)
	reconcileNow(t, m)
	if got := f.segmentLists(); got != 1 {
		t.Fatalf("segment listings in first tick = %d, want 1", got)
	}
	if len(f.jobIDs()) != 2 {
		t.Fatalf("jobs = %v, want two independent drain jobs", f.jobIDs())
	}
	reconcileNow(t, m)
	if got := f.segmentLists(); got != 2 {
		t.Fatalf("segment listings after two ticks = %d, want 2", got)
	}
}

func TestConfigRejectsOwnershipConflicts(t *testing.T) {
	base := func() Config {
		return Config{Mode: ModeEnforce, Pools: []PoolConfig{{
			Name: "primary", MasterURL: "http://127.0.0.1:19003",
		}}}
	}
	cfg := base()
	cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{
		{Node: "node-a", Segments: []string{"seg-a"}},
		{Node: "node-b", Segments: []string{"seg-a"}},
	}
	if _, err := compileConfig(cfg); err == nil {
		t.Fatal("a segment statically mapped to two nodes was accepted")
	}
	cfg = base()
	cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{{Node: "node-a", Segments: []string{"seg-a"}}}
	cfg.Pools[0].ForeignSegments = []string{"seg-a"}
	if _, err := compileConfig(cfg); err == nil {
		t.Fatal("a segment both mapped and declared foreign was accepted")
	}
	cfg = base()
	cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{
		{Node: "node-a", Hosts: []string{"storage-a"}},
		{Node: "node-b", Hosts: []string{"storage-a:1234"}},
	}
	if _, err := compileConfig(cfg); err == nil {
		t.Fatal("one endpoint host mapped to two nodes was accepted")
	}
	cfg = base()
	cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{{Node: "node-a"}}
	if _, err := compileConfig(cfg); err == nil {
		t.Fatal("an empty node ownership entry was accepted")
	}
}
