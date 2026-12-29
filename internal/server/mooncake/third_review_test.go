package mooncake

import (
	"strings"
	"testing"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// Two nodes scheduled to drain in the same controller pass share the tick's
// listing. Neither may select a segment on the other, because the first job
// makes that segment DRAINING before the second job is created.
func TestSimultaneousDrainsSkipTargetsOnDrainingNodes(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	f.addSegment("seg-b", "192.0.2.11:50052", 4<<30, 0)
	f.addSegment("seg-common", "192.0.2.12:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].TargetSegments = []string{"seg-a", "seg-b", "seg-common"}
	})
	nodeA := testNode("node-a", "192.0.2.10", store.NodeDraining)
	nodeA.ID = 1
	nodeB := testNode("node-b", "192.0.2.11", store.NodeDraining)
	nodeB.ID = 2
	nodeC := testNode("node-common", "192.0.2.12", store.NodeSchedulable)
	nodeC.ID = 3
	m.nodeFacts = nodeFactsOf(nodeA, nodeB, nodeC)

	reconcileNow(t, m)
	if jobs := f.jobIDs(); len(jobs) != 2 {
		t.Fatalf("drain jobs = %v, want one per draining node", jobs)
	}
	for _, nodeUUID := range []string{nodeA.UUID, nodeB.UUID} {
		tsk := taskFor(t, m, nodeUUID, "primary")
		if tsk == nil || tsk.Phase != phaseDraining || tsk.JobID == "" || tsk.LastError != "" {
			t.Fatalf("task for %s = %+v, want an active drain without an error", nodeUUID, tsk)
		}
		job := f.jobByID(tsk.JobID)
		if job == nil || len(job.targets) != 1 || job.targets[0] != "seg-common" {
			t.Fatalf("drain job targets for %s = %+v, want only seg-common", nodeUUID, job)
		}
	}
	for _, name := range []string{"seg-a", "seg-b"} {
		if got := f.segmentStatus(name); got != segmentDraining {
			t.Fatalf("segment %s status = %q, want DRAINING", name, got)
		}
	}
}

// A target segment still listed as OK is not usable when its node is already
// scheduled to drain: the drain has not reached the master yet, but the node
// is on its way out of the pool.
func TestDrainFailsClearlyWhenOnlyTargetsBelongToDrainingNodes(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	f.addSegment("seg-b", "192.0.2.11:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].TargetSegments = []string{"seg-b"}
	})
	nodeA := testNode("node-a", "192.0.2.10", store.NodeDraining)
	nodeA.ID = 1
	nodeB := testNode("node-b", "192.0.2.11", store.NodeDraining)
	nodeB.ID = 2
	m.nodeFacts = nodeFactsOf(nodeA, nodeB)

	reconcileNow(t, m)
	if jobs := f.jobIDs(); len(jobs) != 0 {
		t.Fatalf("jobs = %v, want none when every configured target belongs to a draining node", jobs)
	}
	if got := f.segmentStatus("seg-b"); got != segmentOK {
		t.Fatalf("target segment was modified: status = %q, want OK", got)
	}
	tsk := taskFor(t, m, nodeA.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseFailed || !strings.Contains(tsk.LastError, "no usable target_segments") ||
		!strings.Contains(tsk.LastError, "seg-b belongs to node node-b, which is draining") {
		t.Fatalf("task = %+v, want a clear unusable-target failure", tsk)
	}
}

// A master 409 means a segment changed after the listing (for example an
// untracked drain started). It is not a terminal drain failure: the next
// reconcile reads the listing again and retries.
func TestCreatingDrainJobTreatsConflictAsRetryable(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	f.addSegment("seg-b", "192.0.2.11:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].TargetSegments = []string{"seg-b"}
	})
	nodeA := testNode("node-a", "192.0.2.10", store.NodeDraining)
	nodeA.ID = 1
	nodeB := testNode("node-b", "192.0.2.11", store.NodeSchedulable)
	nodeB.ID = 2
	m.nodeFacts = nodeFactsOf(nodeA, nodeB)
	f.conflictNextDrainJob()

	reconcileNow(t, m)
	tsk := taskFor(t, m, nodeA.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDraining || tsk.JobID != "" || tsk.LastError == "" {
		t.Fatalf("task after a 409 = %+v, want draining with the conflict recorded and no job", tsk)
	}
	if jobs := f.jobIDs(); len(jobs) != 0 {
		t.Fatalf("jobs after a refused creation = %v", jobs)
	}

	reconcileNow(t, m)
	tsk = taskFor(t, m, nodeA.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDraining || tsk.JobID == "" || tsk.LastError != "" {
		t.Fatalf("task after retry = %+v, want a new job and no error", tsk)
	}
	if jobs := f.jobIDs(); len(jobs) != 1 {
		t.Fatalf("jobs after retry = %v, want one", jobs)
	}
}
