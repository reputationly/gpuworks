package mooncake

import (
	"context"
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

// checkNodeStop is the stop/uninstall gate. It is intentionally strict:
// while the module is enabled it must be able to verify the node with every
// configured pool. Missing reachability is not proof of safety.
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
	now := m.now().UTC()
	for _, p := range m.cfg.pools {
		if p.protects(info) {
			return protectedRefusal()
		}
		var t *task
		for i := range tasks {
			if tasks[i].PoolName == p.name {
				copy := tasks[i]
				t = &copy
				break
			}
		}
		if t == nil {
			segments, err := m.segments(ctx, p)
			if err != nil {
				return masterUnavailableRefusal(err)
			}
			if len(m.discoverSegmentNames(p, info, segments)) == 0 {
				continue // this node is not part of this pool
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
			if err := m.gateVerifyDrained(ctx, p, info, t, actor, now); err != nil {
				return err
			}
		case phaseDraining:
			m.signal()
			return drainPendingRefusal()
		case phaseFailed:
			return drainFailedRefusal(t.LastError)
		case phaseRestoring:
			return drainRequiredRefusal()
		default:
			return drainFailedRefusal("the Mooncake maintenance state is unknown")
		}
	}
	return nil
}

// discoverSegmentNames maps one node's segments using the live master
// listing plus the configured static fallback. A segment is included only
// when its te_endpoint host matches one of the node's addresses, or when the
// node's configured mapping names it. Segments of other nodes are never
// returned.
func (m *Module) discoverSegmentNames(p *pool, info nodeInfo, segments []Segment) []string {
	names := map[string]bool{}
	for _, name := range p.nodeSegments[info.UUID] {
		if name != "" {
			names[name] = true
		}
	}
	addrs := nodeAddresses(info)
	for _, segment := range segments {
		if segment.Name == "" {
			continue
		}
		if host := hostOnly(segment.TEEndpoint); host != "" && addrs[host] {
			names[segment.Name] = true
		}
	}
	out := make([]string, 0, len(names))
	for name := range names {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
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

// applyDetails refreshes capacity figures on tracked segments from a live
// listing. Missing listing entries keep their last known figures.
func applyDetails(segments []taskSegment, byName map[string]Segment) {
	for i := range segments {
		if detail, ok := byName[segments[i].Name]; ok {
			segments[i].CapacityBytes = detail.AllocatorCapacityBytes
			segments[i].UsedBytes = detail.AllocatorUsedBytes
		}
	}
}
