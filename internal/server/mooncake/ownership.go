package mooncake

import (
	"fmt"
	"sort"
	"strings"
)

// segmentClass is the outcome of the one ownership rule shared by inventory,
// reconciliation and the node stop gate.
type segmentClass string

const (
	ownedByNode     segmentClass = "owned"
	declaredForeign segmentClass = "external"
	unknownOwner    segmentClass = "unknown"
)

type ownedSegment struct {
	Segment   Segment
	Class     segmentClass
	NodeUUID  string
	NodeName  string
	Reason    string
	Protected bool
}

// ownershipResolution is every segment of one pool with its classification.
type ownershipResolution struct {
	Ordered []ownedSegment
	ByName  map[string]ownedSegment
}

func (r ownershipResolution) ownedBy(nodeUUID string) []ownedSegment {
	out := make([]ownedSegment, 0)
	for _, segment := range r.Ordered {
		if segment.Class == ownedByNode && segment.NodeUUID == nodeUUID {
			out = append(out, segment)
		}
	}
	return out
}

func (r ownershipResolution) blockingUnknown() []ownedSegment {
	out := make([]ownedSegment, 0)
	for _, segment := range r.Ordered {
		if segment.Class == unknownOwner && listingStatusName(segment.Segment.Status) != segmentDrained {
			out = append(out, segment)
		}
	}
	return out
}

func (r ownershipResolution) external() []ownedSegment {
	out := make([]ownedSegment, 0)
	for _, segment := range r.Ordered {
		if segment.Class == declaredForeign {
			out = append(out, segment)
		}
	}
	return out
}

// resolveOwnership applies the single ownership rule:
//   - a segment named in foreign_segments is declared external;
//   - a segment mapped by node_segments belongs to that node (a missing node
//     is unknown, not a silent fallback);
//   - otherwise its te_endpoint host must match exactly one node;
//   - everything else is unknown, with the reason shown to the operator.
//
// Static mapping wins over address matching. Nothing here chooses the first
// candidate: duplicate or ambiguous matches stay unknown.
func resolveOwnership(p *pool, segments []Segment, nodes []nodeInfo) ownershipResolution {
	out := ownershipResolution{ByName: map[string]ownedSegment{}}
	byUUID := make(map[string]nodeInfo, len(nodes))
	hostNodes := map[string][]string{}
	for _, node := range nodes {
		byUUID[node.UUID] = node
		for host := range nodeAddresses(node) {
			hostNodes[host] = appendUniqueString(hostNodes[host], node.UUID)
		}
	}
	staticOwners := map[string][]string{}
	for nodeUUID, names := range p.nodeSegments {
		for _, name := range names {
			staticOwners[name] = appendUniqueString(staticOwners[name], nodeUUID)
		}
	}
	staticHosts := map[string][]string{}
	for nodeUUID, hosts := range p.nodeHosts {
		for _, host := range hosts {
			staticHosts[host] = appendUniqueString(staticHosts[host], nodeUUID)
		}
	}
	ordered := append([]Segment(nil), segments...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Name < ordered[j].Name })
	for _, segment := range ordered {
		resolved := ownedSegment{Segment: segment}
		host := hostOnly(segment.TEEndpoint)
		exact := staticOwners[segment.Name]
		aliases := staticHosts[host]
		switch {
		case p.foreign[segment.Name]:
			resolved.Class = declaredForeign
		case len(exact) > 1:
			resolved.Class = unknownOwner
			resolved.Reason = fmt.Sprintf("node_segments maps it to multiple nodes (%s)", strings.Join(exact, ", "))
		case len(exact) == 1:
			owner := exact[0]
			if len(aliases) > 1 || (len(aliases) == 1 && aliases[0] != owner) {
				resolved.Class = unknownOwner
				resolved.Reason = fmt.Sprintf("node_segments maps the segment to node %q but endpoint host %q is mapped to %s", owner, host, strings.Join(aliases, ", "))
			} else if node, ok := byUUID[owner]; ok {
				resolved.Class = ownedByNode
				resolved.NodeUUID, resolved.NodeName = node.UUID, node.Name
				resolved.Protected = p.protects(node)
			} else {
				resolved.Class = unknownOwner
				resolved.Reason = fmt.Sprintf("node_segments maps it to node %q, which does not exist", owner)
			}
		case len(aliases) > 1:
			resolved.Class = unknownOwner
			resolved.Reason = fmt.Sprintf("endpoint host %q is mapped to multiple nodes (%s)", host, strings.Join(aliases, ", "))
		case len(aliases) == 1:
			owner := aliases[0]
			if node, ok := byUUID[owner]; ok {
				resolved.Class = ownedByNode
				resolved.NodeUUID, resolved.NodeName = node.UUID, node.Name
				resolved.Protected = p.protects(node)
			} else {
				resolved.Class = unknownOwner
				resolved.Reason = fmt.Sprintf("endpoint host %q is mapped to node %q, which does not exist", host, owner)
			}
		default:
			candidates := hostNodes[host]
			switch {
			case host == "":
				resolved.Class = unknownOwner
				resolved.Reason = "the segment has no usable te_endpoint host"
			case len(candidates) == 0:
				resolved.Class = unknownOwner
				resolved.Reason = fmt.Sprintf("no GPUWorks node has address %q; configure node_segments or foreign_segments", host)
			case len(candidates) > 1:
				resolved.Class = unknownOwner
				resolved.Reason = fmt.Sprintf("te_endpoint host %q matches multiple nodes (%s)", host, strings.Join(candidates, ", "))
			default:
				node := byUUID[candidates[0]]
				resolved.Class = ownedByNode
				resolved.NodeUUID, resolved.NodeName = node.UUID, node.Name
				resolved.Protected = p.protects(node)
			}
		}
		out.Ordered = append(out.Ordered, resolved)
		out.ByName[resolved.Segment.Name] = resolved
	}
	return out
}

func appendUniqueString(list []string, value string) []string {
	for _, existing := range list {
		if existing == value {
			return list
		}
	}
	return append(list, value)
}

// unknownDetail renders the unknown segments of one pool for a refusal and
// for the pool warning shown in the console.
func unknownDetail(pool string, unknown []ownedSegment) string {
	if len(unknown) == 0 {
		return ""
	}
	parts := make([]string, 0, len(unknown))
	for _, segment := range unknown {
		parts = append(parts, fmt.Sprintf("%s (%s): %s", segment.Segment.Name, segment.Segment.TEEndpoint, segment.Reason))
	}
	return fmt.Sprintf("pool %s has unclassified Mooncake segments: %s", pool, strings.Join(parts, "; "))
}
