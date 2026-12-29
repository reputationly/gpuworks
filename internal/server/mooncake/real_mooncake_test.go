package mooncake

import (
	"context"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// TestRealMooncakeDrainGateAndRemount is an opt-in contract test against an
// isolated real Mooncake 0.3.14 master and clients. Normal tests skip it.
// Set GPUWORKS_REAL_MOONCAKE_URL and GPUWORKS_REAL_MOONCAKE_REMOUNT_CMD.
func TestRealMooncakeDrainGateAndRemount(t *testing.T) {
	masterURL := strings.TrimSpace(os.Getenv("GPUWORKS_REAL_MOONCAKE_URL"))
	if masterURL == "" {
		t.Skip("set GPUWORKS_REAL_MOONCAKE_URL to run against a real isolated Mooncake master")
	}
	remountCmd := strings.TrimSpace(os.Getenv("GPUWORKS_REAL_MOONCAKE_REMOUNT_CMD"))
	if remountCmd == "" {
		t.Fatal("GPUWORKS_REAL_MOONCAKE_REMOUNT_CMD is required for the remount half of this test")
	}
	source := strings.TrimSpace(os.Getenv("GPUWORKS_REAL_MOONCAKE_SOURCE"))
	if source == "" {
		source = "127.0.0.1:16052"
	}
	target := strings.TrimSpace(os.Getenv("GPUWORKS_REAL_MOONCAKE_TARGET"))
	if target == "" {
		target = "127.0.0.1:16053"
	}
	base, err := url.Parse(masterURL)
	if err != nil {
		t.Fatal(err)
	}
	client := newMasterClient(base, 5*time.Second)
	ctx := context.Background()
	segments, err := client.Segments(ctx)
	if err != nil {
		t.Fatalf("read real master segments: %v", err)
	}
	byName := segmentDetailsByName(segments)
	sourceSeg, ok := byName[source]
	if !ok {
		t.Fatalf("real master does not list source segment %q; segments: %+v", source, segments)
	}
	targetSeg, ok := byName[target]
	if !ok || targetSeg.Status != segmentOK {
		t.Fatalf("real master target %q is not OK: %+v", target, targetSeg)
	}
	if sourceSeg.Status != segmentOK {
		t.Fatalf("real master source %q is %q, reset the isolated harness before running this test", source, sourceSeg.Status)
	}

	m, _ := newTestModule(t, masterURL, func(cfg *Config) {
		cfg.Pools[0].Name = "real"
		cfg.Pools[0].DrainTimeout = "30s"
		cfg.Pools[0].Timeout = "5s"
		cfg.Pools[0].MaxConcurrency = 2
		// Include the source deliberately: the module must remove it before
		// calling the real master, which rejects a source/target overlap.
		cfg.Pools[0].TargetSegments = []string{source, target}
		cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{
			{Node: "real-node-a", Segments: []string{source}},
			{Node: "real-node-b", Segments: []string{target}},
		}
	})
	nodeA := &store.Node{ID: 101, UUID: "real-node-a", Name: "real-node-a", Hostname: "real-node-a.example", Scheduling: store.NodeDraining}
	nodeB := &store.Node{ID: 102, UUID: "real-node-b", Name: "real-node-b", Hostname: "real-node-b.example", Scheduling: store.NodeSchedulable}
	m.nodeFacts = nodeFactsOf(nodeA, nodeB)

	wait := func(timeout time.Duration, done func(*task) bool) *task {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for {
			m.reconcileAll(ctx)
			tsk := taskFor(t, m, nodeA.UUID, "real")
			if done(tsk) {
				return tsk
			}
			if tsk != nil && tsk.Phase == phaseFailed {
				t.Fatalf("real drain failed: %+v", tsk)
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for real Mooncake state; task=%+v", tsk)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}

	wait(20*time.Second, func(tsk *task) bool { return tsk != nil && tsk.Phase == phaseDrained })
	if status, err := client.SegmentStatus(ctx, source); err != nil || segmentLifecycleName(status) != segmentDrained {
		t.Fatalf("real source after drain = %+v, %v; want DRAINED", status, err)
	}
	if err := m.AllowNodeStop(ctx, nodeA, "real-test"); err != nil {
		t.Fatalf("real delete gate refused a drained node: %v", err)
	}

	nodeA.Scheduling = store.NodeSchedulable
	tsk := wait(10*time.Second, func(tsk *task) bool {
		return tsk != nil && tsk.Phase == phaseAwaitingRemount
	})
	if tsk.JobID != "" {
		t.Fatalf("awaiting-remount task still owns a job: %+v", tsk)
	}
	if status, err := client.SegmentStatus(ctx, source); err != nil || segmentLifecycleName(status) != segmentDrained {
		t.Fatalf("real source before client remount = %+v, %v; want still DRAINED", status, err)
	}

	cmd := exec.Command("sh", "-c", remountCmd)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("real client remount command failed: %v\n%s", err, out)
	}
	wait(20*time.Second, func(tsk *task) bool { return tsk == nil })
	if status, err := client.SegmentStatus(ctx, source); err != nil || segmentLifecycleName(status) != segmentOK {
		t.Fatalf("real source after client remount = %+v, %v; want OK", status, err)
	}
}
