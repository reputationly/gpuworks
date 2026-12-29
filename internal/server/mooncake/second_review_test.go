package mooncake

import (
	"context"
	"strings"
	"testing"

	"gpuworks.ai/gpuworks/internal/server/deployment"
	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/store"
)

func forcedStop(admin bool, purpose deployment.NodeStopPurpose) deployment.NodeStopRequest {
	return deployment.NodeStopRequest{Force: true, Administrator: admin, Purpose: purpose}
}

func hasEvent(t *testing.T, m *Module, nodeUUID, action string) bool {
	t.Helper()
	events, err := m.repo.events(nodeUUID, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Action == action {
			return true
		}
	}
	return false
}

func TestDrainJobSuccessProvesDisappearedSegments(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	if job == nil {
		t.Fatal("no drain job")
	}

	// The job completes, then the client disappears before the next tick.
	f.setJobState(job.id, jobSuccess, "")
	f.removeSegment("seg-a")
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseDrained || tsk.JobID != "" || tsk.LastError != "" {
		t.Fatalf("successful job lost when its segment disappeared: %+v", tsk)
	}
	if err := m.AllowNodeStop(context.Background(), node, "admin"); err != nil {
		t.Fatalf("delete gate refused a job proven drained after the segment disappeared: %v", err)
	}
}

func TestFailedTaskKeepsErrorUntilOperatorAction(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	f.setJobState(job.id, jobFailed, "not enough target capacity")
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseFailed || tsk.LastError == "" {
		t.Fatalf("failed task = %+v", tsk)
	}
	want := tsk.LastError
	for i := 0; i < 3; i++ {
		reconcileNow(t, m)
		if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.LastError != want {
			t.Fatalf("tick %d cleared the failure reason: %+v (want %q)", i+1, tsk, want)
		}
	}
	f.setDown(true)
	reconcileNow(t, m)
	f.setDown(false)
	reconcileNow(t, m)
	if tsk := taskFor(t, m, node.UUID, "primary"); tsk == nil || tsk.LastError != want {
		t.Fatalf("master outage changed a failed task's reason: %+v (want %q)", tsk, want)
	}
	err := m.AllowNodeStop(context.Background(), node, "admin")
	requireCode(t, err, messages.ErrorMooncakeDrainFailed)
	if err == nil || !strings.Contains(err.Error(), "not enough target capacity") {
		t.Fatalf("gate lost the failure detail: %v", err)
	}
}

func TestDeadNodeForceExitRequiresOfflineAbsentAndAdmin(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeDraining)
	node.State = store.NodeStateOnline
	m.nodeFacts = nodeFactsOf(node)
	reconcileNow(t, m)
	job := f.latestJob()
	f.removeSegment("seg-a")
	f.setJobState(job.id, jobFailed, "client disappeared")
	reconcileNow(t, m)
	tsk := taskFor(t, m, node.UUID, "primary")
	if tsk == nil || tsk.Phase != phaseFailed {
		t.Fatalf("setup did not leave a failed task: %+v", tsk)
	}
	ctx := context.Background()
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeDrainFailed)

	// Still online: force does not release it.
	requireCode(t, m.AllowNodeStopRequest(ctx, node, "admin", forcedStop(true, deployment.NodeStopDelete)), messages.ErrorMooncakeDrainFailed)

	node.State = store.NodeStateOffline
	// A non-administrator's force is ordinary force removal, not an override.
	requireCode(t, m.AllowNodeStopRequest(ctx, node, "member", forcedStop(false, deployment.NodeStopDelete)), messages.ErrorMooncakeDrainFailed)
	// Master unreachable: the reviewer's dead-node exit requires a fresh list.
	f.setDown(true)
	requireCode(t, m.AllowNodeStopRequest(ctx, node, "admin", forcedStop(true, deployment.NodeStopDelete)), messages.ErrorMooncakeMasterUnavailable)
	f.setDown(false)

	if err := m.AllowNodeStopRequest(ctx, node, "admin", forcedStop(true, deployment.NodeStopDelete)); err != nil {
		t.Fatalf("admin force did not release a confirmed-offline, segment-free node: %v", err)
	}
	if !hasEvent(t, m, node.UUID, "force_stop") {
		t.Fatal("force stop was allowed without a Mooncake audit event")
	}
}

func TestDeadNodeForceExitDoesNotBypassLiveOrUnknownSegments(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-live", "192.0.2.30:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-live", "192.0.2.30", store.NodeSchedulable)
	node.State = store.NodeStateOffline
	m.nodeFacts = nodeFactsOf(node)
	requireCode(t, m.AllowNodeStopRequest(context.Background(), node, "admin", forcedStop(true, deployment.NodeStopDelete)),
		messages.ErrorMooncakeDrainRequired)

	f2 := newFakeMaster(t)
	f2.addSegment("seg-unknown", "198.51.100.30:50052", 4<<30, 0)
	m2, _ := newTestModule(t, f2.server.URL, nil)
	node2 := testNode("node-other", "192.0.2.31", store.NodeSchedulable)
	node2.State = store.NodeStateOffline
	m2.nodeFacts = nodeFactsOf(node2)
	requireCode(t, m2.AllowNodeStopRequest(context.Background(), node2, "admin", forcedStop(true, deployment.NodeStopDelete)),
		messages.ErrorMooncakeOwnershipUnknown)
}

func TestProviderForceBypassesOnlyUnavailableMasterWithCleanReachablePools(t *testing.T) {
	f := newFakeMaster(t)
	f.setDown(true)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeSchedulable)
	node.State = store.NodeStateOnline
	m.nodeFacts = nodeFactsOf(node)
	ctx := context.Background()
	requireCode(t, m.AllowNodeStop(ctx, node, "admin"), messages.ErrorMooncakeMasterUnavailable)

	if err := m.AllowNodeStopRequest(ctx, node, "admin", forcedStop(true, deployment.NodeStopProviderPowerOff)); err != nil {
		t.Fatalf("admin force did not bypass an unavailable master for provider power-off: %v", err)
	}
	if !hasEvent(t, m, node.UUID, "force_stop") {
		t.Fatal("provider force bypass was not audited")
	}
	requireCode(t, m.AllowNodeStopRequest(ctx, node, "member", forcedStop(false, deployment.NodeStopProviderRelease)),
		messages.ErrorMooncakeMasterUnavailable)
	requireCode(t, m.AllowNodeStopRequest(ctx, node, "admin", forcedStop(true, deployment.NodeStopDelete)),
		messages.ErrorMooncakeMasterUnavailable)

	// One reachable pool still has a live segment for this node: force must not
	// skip that pool just because another pool's master is unavailable.
	primary := newFakeMaster(t)
	primary.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	secondary := newFakeMaster(t)
	secondary.setDown(true)
	m2, _ := newTestModule(t, primary.server.URL, func(cfg *Config) {
		cfg.Pools = []PoolConfig{
			{Name: "primary", MasterURL: primary.server.URL, Timeout: "2s", DrainTimeout: "10m"},
			{Name: "secondary", MasterURL: secondary.server.URL, Timeout: "2s", DrainTimeout: "10m"},
		}
	})
	node2 := testNode("node-b", "192.0.2.10", store.NodeSchedulable)
	m2.nodeFacts = nodeFactsOf(node2)
	requireCode(t, m2.AllowNodeStopRequest(ctx, node2, "admin", forcedStop(true, deployment.NodeStopProviderRelease)),
		messages.ErrorMooncakeDrainRequired)
}

func TestDrainTargetsAreFilteredToFreshNonSourceOKSegments(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
	f.addSegment("seg-b", "192.0.2.11:50052", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].TargetSegments = []string{"seg-a", "seg-b"}
	})
	nodeA := testNode("node-a", "192.0.2.10", store.NodeDraining)
	nodeA.ID = 1
	nodeB := testNode("node-b", "192.0.2.11", store.NodeSchedulable)
	nodeB.ID = 2
	m.nodeFacts = nodeFactsOf(nodeA, nodeB)
	reconcileNow(t, m)
	job := f.latestJob()
	if job == nil || len(job.targets) != 1 || job.targets[0] != "seg-b" {
		t.Fatalf("drain job targets = %+v, want only non-source OK target seg-b", job)
	}
	if tsk := taskFor(t, m, nodeA.UUID, "primary"); tsk == nil || tsk.Phase != phaseDraining || tsk.LastError != "" {
		t.Fatalf("task after target filtering = %+v", tsk)
	}
}

func TestDrainFailsClearlyWhenConfiguredTargetsAreUnusable(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*fakeMaster)
	}{
		{name: "target is also the source", setup: func(*fakeMaster) {}},
		{name: "target is currently draining", setup: func(f *fakeMaster) {
			f.addSegment("seg-b", "192.0.2.11:50052", 4<<30, 0)
			f.setSegmentStatus("seg-b", segmentDraining)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeMaster(t)
			f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 0)
			tc.setup(f)
			targets := []string{"seg-a"}
			if tc.name == "target is currently draining" {
				targets = []string{"seg-b"}
			}
			m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
				cfg.Pools[0].TargetSegments = targets
			})
			nodeA := testNode("node-a", "192.0.2.10", store.NodeDraining)
			nodeA.ID = 1
			nodes := []*store.Node{nodeA}
			if tc.name == "target is currently draining" {
				nodeB := testNode("node-b", "192.0.2.11", store.NodeSchedulable)
				nodeB.ID = 2
				nodes = append(nodes, nodeB)
			}
			m.nodeFacts = nodeFactsOf(nodes...)
			reconcileNow(t, m)
			tsk := taskFor(t, m, nodeA.UUID, "primary")
			if tsk == nil || tsk.Phase != phaseFailed || !strings.Contains(tsk.LastError, "no usable target_segments") {
				t.Fatalf("task = %+v, want a clear unusable-target failure", tsk)
			}
			if len(f.jobIDs()) != 0 {
				t.Fatalf("a drain job was created with unusable targets: %v", f.jobIDs())
			}
			reconcileNow(t, m)
			if tsk2 := taskFor(t, m, nodeA.UUID, "primary"); tsk2 == nil || tsk2.LastError != tsk.LastError {
				t.Fatalf("failure reason was not preserved: %+v", tsk2)
			}
		})
	}
}

func TestUnknownDrainedSegmentDoesNotBlockNodeRemoval(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-orphan", "198.51.100.20:50052", 4<<30, 0)
	f.setSegmentStatus("seg-orphan", segmentDrained)
	m, _ := newTestModule(t, f.server.URL, nil)
	node := testNode("node-a", "192.0.2.10", store.NodeSchedulable)
	m.nodeFacts = nodeFactsOf(node)
	if err := m.AllowNodeStop(context.Background(), node, "admin"); err != nil {
		t.Fatalf("a DRAINED segment with no owner blocked stale node removal: %v", err)
	}

	f2 := newFakeMaster(t)
	f2.addSegment("seg-unknown", "198.51.100.21:50052", 4<<30, 0)
	f2.setSegmentStatus("seg-unknown", segmentDraining)
	m2, _ := newTestModule(t, f2.server.URL, nil)
	node2 := testNode("node-b", "192.0.2.11", store.NodeSchedulable)
	m2.nodeFacts = nodeFactsOf(node2)
	requireCode(t, m2.AllowNodeStop(context.Background(), node2, "admin"), messages.ErrorMooncakeOwnershipUnknown)
}
