package mooncake

import (
	"fmt"
	"strings"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// drainTargetExclusions holds nodes whose segments must not be chosen as a
// drain destination because those nodes are leaving the pool themselves. It
// starts from the scheduling intent and stored draining tasks, and learns
// about a node as soon as this pass creates its job. The latter matters when
// several nodes drain in one pass: they share the listing captured before the
// first job existed.
type drainTargetExclusions struct {
	nodes map[string]bool
}

func newDrainTargetExclusions(nodes []nodeInfo, tasks []task) *drainTargetExclusions {
	out := &drainTargetExclusions{nodes: make(map[string]bool)}
	for _, node := range nodes {
		if node.Scheduling == store.NodeDraining {
			out.nodes[node.UUID] = true
		}
	}
	for _, t := range tasks {
		if t.Phase == phaseDraining {
			out.nodes[t.NodeUUID] = true
		}
	}
	return out
}

func (x *drainTargetExclusions) markNodeDraining(nodeUUID string) {
	if x != nil && nodeUUID != "" {
		x.nodes[nodeUUID] = true
	}
}

func (x *drainTargetExclusions) excludes(nodeUUID string) bool {
	return x != nil && nodeUUID != "" && x.nodes[nodeUUID]
}

func resetJobProgress(t *task) {
	t.JobState = ""
	t.JobSucceeded, t.JobFailed, t.JobBlocked, t.JobActive, t.MigratedBytes = 0, 0, 0, 0, 0
	t.JobMessage = ""
}

func listingStatusName(status string) string {
	return strings.ToUpper(strings.TrimSpace(status))
}

func ownedSegmentNames(ownership ownershipResolution, nodeUUID string) []string {
	owned := ownership.ownedBy(nodeUUID)
	names := make([]string, 0, len(owned))
	for _, segment := range owned {
		names = append(names, segment.Segment.Name)
	}
	return names
}

// drainTargets keeps only configured targets that the master will accept for
// this job: not a source, still present and currently allocatable (OK). A
// target that is draining, drained or gone is skipped, as is one belonging to
// a node that is itself draining or already creating its own job in this pass.
// When the operator configured targets but none are usable, this returns an
// error instead of passing an empty list (which would let the master pick an
// arbitrary target).
func drainTargets(p *pool, read *poolRead, sources []string, exclusions *drainTargetExclusions) ([]string, error) {
	if len(p.targetSegments) == 0 {
		return nil, nil
	}
	sourceSet := make(map[string]bool, len(sources))
	for _, source := range sources {
		sourceSet[source] = true
	}
	usable := make([]string, 0, len(p.targetSegments))
	unusable := make([]string, 0, len(p.targetSegments))
	for _, target := range p.targetSegments {
		if sourceSet[target] {
			unusable = append(unusable, target+" is also a drain source")
			continue
		}
		resolved, present := read.Ownership.ByName[target]
		if !present {
			unusable = append(unusable, target+" is not mounted")
			continue
		}
		if status := listingStatusName(resolved.Segment.Status); status != segmentOK {
			unusable = append(unusable, fmt.Sprintf("%s is %s", target, status))
			continue
		}
		if exclusions.excludes(resolved.NodeUUID) {
			owner := resolved.NodeName
			if owner == "" {
				owner = resolved.NodeUUID
			}
			unusable = append(unusable, fmt.Sprintf("%s belongs to node %s, which is draining", target, owner))
			continue
		}
		usable = append(usable, target)
	}
	if len(usable) == 0 {
		return nil, fmt.Errorf("no usable target_segments for this drain: %s", strings.Join(unusable, "; "))
	}
	return usable, nil
}

// pruneUnownedSegments drops tracked segments that are still mounted in the
// pool but are now classified as external, unknown or owned by another node.
// A segment that is simply absent stays tracked so its drain proof can be
// checked.
func pruneUnownedSegments(t *task, nodeUUID string, ownership ownershipResolution) bool {
	out := t.Segments[:0]
	removed := false
	for _, segment := range t.Segments {
		resolved, present := ownership.ByName[segment.Name]
		if present && !(resolved.Class == ownedByNode && resolved.NodeUUID == nodeUUID) {
			removed = true
			continue
		}
		out = append(out, segment)
	}
	t.Segments = out
	return removed
}
