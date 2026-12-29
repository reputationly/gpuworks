package mooncake

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"gpuworks.ai/gpuworks/internal/server/messages"
	"gpuworks.ai/gpuworks/internal/server/store"
)

func errorParams(detail string) map[string]any {
	params := make(map[string]any, 1)
	params["error"] = detail
	return params
}

func refusal(code, fallback string, params map[string]any, cause error) error {
	if cause != nil {
		return messages.WrapProductError(code, fallback, params, cause)
	}
	return messages.NewProductError(code, fallback, params)
}

func protectedRefusal() error {
	return refusal(messages.ErrorMooncakeNodeProtected,
		"this node is protected in the Mooncake configuration and cannot be uninstalled while Mooncake governance is enforced", nil, nil)
}

func drainRequiredRefusal() error {
	return refusal(messages.ErrorMooncakeDrainRequired,
		"the node has Mooncake segments or an unfinished Mooncake recovery; set its scheduling to draining and wait for Mooncake to finish draining before uninstalling it", nil, nil)
}

func drainPendingRefusal() error {
	return refusal(messages.ErrorMooncakeDrainPending,
		"Mooncake is still draining segments on this node; wait for the drain job to succeed and retry", nil, nil)
}

func drainFailedRefusal(detail string) error {
	if detail == "" {
		detail = "the last drain attempt did not succeed"
	}
	return refusal(messages.ErrorMooncakeDrainFailed,
		"Mooncake drain failed on this node: "+detail+". Fix the cause and retry from the Mooncake page", errorParams(detail), nil)
}

func masterUnavailableRefusal(err error) error {
	detail := "no answer"
	if err != nil {
		detail = err.Error()
	}
	return refusal(messages.ErrorMooncakeMasterUnavailable,
		"the Mooncake master could not be verified, so the node was retained: "+detail, errorParams(detail), err)
}

func ownershipUnknownRefusal(detail string) error {
	return refusal(messages.ErrorMooncakeOwnershipUnknown,
		"the node was retained because Mooncake has segments whose owner cannot be confirmed: "+detail, errorParams(detail), nil)
}

// checkNodeStop is the stop/uninstall gate. It reads every configured pool
// and uses the one ownership resolver shared with the UI and controller.
// Unknown segments in any pool block removal; explicitly declared foreign
// segments do not. A declared GPUWorks node's task is verified against the
// same fresh listing.
func (m *Module) checkNodeStop(ctx context.Context, node *store.Node, actor string) error {
	if node == nil {
		return fmt.Errorf("mooncake: node stop gate received no node")
	}
	info := nodeInfoFromNode(node)
	m.rememberNode(info)
	if m.nodeProtected(node.UUID) {
		return protectedRefusal()
	}
	unlock := m.locks.lock(node.UUID)
	defer unlock()
	tasks, err := m.repo.tasksForNode(node.UUID)
	if err != nil {
		return drainFailedRefusal("could not read Mooncake maintenance records: " + err.Error())
	}
	nodes, err := m.nodeInfos(ctx)
	if err != nil {
		return drainFailedRefusal("could not read node address facts: " + err.Error())
	}
	reads := m.readPools(ctx, nodes)
	now := m.now().UTC()
	for _, p := range m.cfg.pools {
		if p.protects(info) {
			return protectedRefusal()
		}
		read := readForPool(reads, p.name)
		if read == nil {
			continue
		}
		if read.Err != nil {
			return masterUnavailableRefusal(read.Err)
		}
		unknown := read.Ownership.unknown()
		if len(unknown) > 0 {
			return ownershipUnknownRefusal(unknownDetail(p.name, unknown))
		}
		owned := read.Ownership.ownedBy(node.UUID)
		var t *task
		for i := range tasks {
			if tasks[i].PoolName == p.name {
				copy := tasks[i]
				t = &copy
				break
			}
		}
		if t == nil {
			if len(owned) == 0 {
				continue
			}
			if node.Scheduling != store.NodeDraining {
				return drainRequiredRefusal()
			}
			if _, _, err := m.repo.ensureTask(info, p.name, actor, now); err != nil {
				return drainFailedRefusal("could not start Mooncake maintenance: " + err.Error())
			}
			m.signal()
			return drainPendingRefusal()
		}
		switch t.Phase {
		case phaseDrained:
			if node.Scheduling == store.NodeSchedulable {
				return drainRequiredRefusal()
			}
			if err := m.clearTaskError(t, now); err != nil && !errors.Is(err, errTaskDeleted) {
				return drainFailedRefusal("could not record Mooncake verification: " + err.Error())
			}
			if err := m.reconcileDrained(info, read, t, now); err != nil {
				if errors.Is(err, errTaskDeleted) {
					continue
				}
				return drainFailedRefusal("could not record Mooncake verification: " + err.Error())
			}
			switch t.Phase {
			case phaseDrained:
				// verified; continue to the next pool
			case phaseDraining:
				m.signal()
				return drainPendingRefusal()
			case phaseFailed:
				return drainFailedRefusal(t.LastError)
			default:
				return drainFailedRefusal("the Mooncake maintenance state is unknown")
			}
		case phaseDraining:
			m.signal()
			return drainPendingRefusal()
		case phaseFailed:
			return drainFailedRefusal(t.LastError)
		case phaseRestoring, phaseAwaitingRemount:
			if node.Scheduling == store.NodeDraining {
				m.signal()
				return drainPendingRefusal()
			}
			return drainRequiredRefusal()
		default:
			return drainFailedRefusal("the Mooncake maintenance state is unknown")
		}
	}
	return nil
}

// mergeSegments adds missing names to a task's segment list. Existing rows
// keep their drain proof. It returns the updated list and whether anything
// was added.
func mergeSegments(current []taskSegment, names []string) ([]taskSegment, bool) {
	have := make(map[string]bool, len(current))
	for _, seg := range current {
		have[seg.Name] = true
	}
	added := false
	for _, name := range names {
		if name == "" || have[name] {
			continue
		}
		current = append(current, taskSegment{Name: name})
		have[name] = true
		added = true
	}
	sort.Slice(current, func(i, j int) bool { return current[i].Name < current[j].Name })
	return current, added
}

func segmentByName(segments []taskSegment, name string) *taskSegment {
	for i := range segments {
		if segments[i].Name == name {
			return &segments[i]
		}
	}
	return nil
}

func segmentLifecycleName(status SegmentStatus) string {
	if status.StatusName != "" {
		return strings.ToUpper(status.StatusName)
	}
	switch status.Status {
	case 0:
		return "UNDEFINED"
	case 1:
		return segmentOK
	case 2:
		return segmentDraining
	case 3:
		return segmentDrained
	case 4:
		return "GRACEFULLY_UNMOUNTING"
	case 5:
		return "UNMOUNTING"
	default:
		return fmt.Sprintf("UNKNOWN_%d", status.Status)
	}
}

func segmentDetailsByName(segments []Segment) map[string]Segment {
	out := make(map[string]Segment, len(segments))
	for _, segment := range segments {
		if segment.Name != "" {
			out[segment.Name] = segment
		}
	}
	return out
}

func detailText(segments []taskSegment) string {
	names := make([]string, 0, len(segments))
	for _, segment := range segments {
		names = append(names, segment.Name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// applyListingDetails refreshes registered capacity and allocator usage on
// tracked segments. Missing entries keep their last known figures.
func applyListingDetails(t *task, ownership ownershipResolution) {
	for i := range t.Segments {
		if resolved, ok := ownership.ByName[t.Segments[i].Name]; ok {
			t.Segments[i].CapacityBytes = resolved.Segment.SizeBytes
			t.Segments[i].UsedBytes = resolved.Segment.AllocatorUsedBytes
		}
	}
}
