package mooncake

import (
	"fmt"
	"strings"
)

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
// target that is draining, drained or gone is skipped. When the operator
// configured targets but none are usable, this returns an error instead of
// passing an empty list (which would let the master pick an arbitrary target).
func drainTargets(p *pool, read *poolRead, sources []string) ([]string, error) {
	if len(p.targetSegments) == 0 {
		return nil, nil
	}
	sourceSet := make(map[string]bool, len(sources))
	for _, source := range sources {
		sourceSet[source] = true
	}
	usable := make([]string, 0, len(p.targetSegments))
	for _, target := range p.targetSegments {
		if sourceSet[target] {
			continue
		}
		resolved, present := read.Ownership.ByName[target]
		if !present || listingStatusName(resolved.Segment.Status) != segmentOK {
			continue
		}
		usable = append(usable, target)
	}
	if len(usable) == 0 {
		return nil, fmt.Errorf("no usable target_segments for this drain: configured targets are the drain sources, absent, or not OK")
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
