package mooncake

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// inventorySnapshot is the controller's last complete view of every enabled
// pool's segments. It is kept in memory and refreshed on every reconcile
// tick, so the admin page never queries a master itself.
type inventorySnapshot struct {
	RefreshedAt time.Time
	Pools       map[string]inventoryPool
	Groups      []inventoryGroup
}

type inventoryPool struct {
	SegmentCount     int
	MappedSegments   int
	UnmappedSegments int
	CapacityBytes    int64
	UsedBytes        int64
	RefreshedAt      time.Time
}

type inventoryGroup struct {
	Pool          string
	NodeUUID      string
	NodeName      string
	Label         string
	Managed       bool
	Protected     bool
	Segments      []inventorySegment
	CapacityBytes int64
	UsedBytes     int64
}

type inventorySegment struct {
	Name          string
	Status        string
	CapacityBytes int64
	UsedBytes     int64
	ClientID      string
	EndpointHost  string
}

func nodeInfoFromAddress(a store.NodeAddress) nodeInfo {
	name := strings.TrimSpace(a.Name)
	if name == "" {
		name = strings.TrimSpace(a.Hostname)
	}
	if name == "" {
		if len(a.UUID) > 8 {
			name = a.UUID[:8]
		} else {
			name = a.UUID
		}
	}
	info := nodeInfo{ID: a.ID, UUID: a.UUID, Name: name, Hostname: strings.TrimSpace(a.Hostname)}
	for _, raw := range []string{a.LastRemoteAddr, a.ServerDialAddress} {
		if host := hostOnly(raw); host != "" {
			info.Address = host
			break
		}
	}
	return info
}

// nodeInfos reads every GPUWorks node's address facts. nodeFacts is the test
// seam; production reads through the extension Host's narrow read.
func (m *Module) nodeInfos(ctx context.Context) ([]nodeInfo, error) {
	if m.nodeFacts != nil {
		return m.nodeFacts(ctx)
	}
	if m.host == nil {
		return nil, errors.New("mooncake: node facts are unavailable without a host")
	}
	rows, err := m.host.NodeAddresses(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]nodeInfo, 0, len(rows))
	for _, row := range rows {
		out = append(out, nodeInfoFromAddress(row))
	}
	return out, nil
}

// refreshInventories polls each configured master's segment listing and
// rebuilds the in-memory capacity snapshot. A master error leaves that pool
// out of the new snapshot (its health records the error); if no pool answered,
// the previous snapshot is kept so the page can show it as last known.
func (m *Module) refreshInventories(ctx context.Context) {
	if m.cfg == nil || m.host == nil && m.nodeFacts == nil {
		return
	}
	nodes, err := m.nodeInfos(ctx)
	if err != nil {
		m.log.Warn("mooncake inventory could not read node addresses", "err", err)
		return
	}
	now := m.now().UTC()
	snapshot := &inventorySnapshot{RefreshedAt: now, Pools: map[string]inventoryPool{}}
	refreshed := 0
	for _, p := range m.cfg.pools {
		if ctx.Err() != nil {
			return
		}
		segments, err := m.segments(ctx, p)
		if err != nil {
			continue
		}
		refreshed++
		poolView, groups := inventoryForPool(p, segments, nodes, now)
		snapshot.Pools[p.name] = poolView
		snapshot.Groups = append(snapshot.Groups, groups...)
	}
	if refreshed == 0 {
		return
	}
	sort.SliceStable(snapshot.Groups, func(i, j int) bool {
		left, right := snapshot.Groups[i], snapshot.Groups[j]
		if left.Pool != right.Pool {
			return left.Pool < right.Pool
		}
		if left.Managed != right.Managed {
			return left.Managed
		}
		leftName, rightName := left.NodeName, right.NodeName
		if !left.Managed {
			leftName, rightName = left.Label, right.Label
		}
		return leftName < rightName
	})
	m.inventoryMu.Lock()
	m.inventory = snapshot
	m.inventoryMu.Unlock()
}

func (m *Module) inventorySnapshot() *inventorySnapshot {
	m.inventoryMu.RLock()
	defer m.inventoryMu.RUnlock()
	return m.inventory
}

// inventoryForPool turns one master listing into pool totals and local
// capacity groups. A segment maps to a node by the pool's static node_segments
// first, then by a unique match between its transport endpoint host and the
// nodes' observed addresses/hostnames/names. A missing or ambiguous match is
// shown as unmanaged and is never operated on by the gate.
func inventoryForPool(p *pool, segments []Segment, nodes []nodeInfo, now time.Time) (inventoryPool, []inventoryGroup) {
	out := inventoryPool{RefreshedAt: now}
	byUUID := make(map[string]nodeInfo, len(nodes))
	hostNodes := map[string][]string{}
	for _, n := range nodes {
		byUUID[n.UUID] = n
		for host := range nodeAddresses(n) {
			hostNodes[host] = append(hostNodes[host], n.UUID)
		}
	}
	static := map[string][]string{}
	for nodeUUID, names := range p.nodeSegments {
		if _, ok := byUUID[nodeUUID]; !ok {
			continue
		}
		for _, name := range names {
			static[name] = append(static[name], nodeUUID)
		}
	}
	groups := map[string]*inventoryGroup{}
	for _, seg := range segments {
		out.SegmentCount++
		out.CapacityBytes += seg.AllocatorCapacityBytes
		out.UsedBytes += seg.AllocatorUsedBytes
		host := hostOnly(seg.TEEndpoint)
		candidates := static[seg.Name]
		if len(candidates) == 0 {
			candidates = hostNodes[host]
		}
		var (
			node   nodeInfo
			mapped bool
		)
		if len(candidates) == 1 {
			if n, ok := byUUID[candidates[0]]; ok {
				node, mapped = n, true
			}
		}
		segment := inventorySegment{
			Name: seg.Name, Status: seg.Status, CapacityBytes: seg.AllocatorCapacityBytes,
			UsedBytes: seg.AllocatorUsedBytes, ClientID: seg.ClientID, EndpointHost: host,
		}
		var key string
		var group *inventoryGroup
		if mapped {
			out.MappedSegments++
			key = "node|" + node.UUID
			group = groups[key]
			if group == nil {
				group = &inventoryGroup{
					Pool: p.name, NodeUUID: node.UUID, NodeName: node.Name,
					Managed: true, Protected: p.protects(node),
				}
				groups[key] = group
			}
		} else {
			out.UnmappedSegments++
			label := host
			if label == "" {
				label = strings.TrimSpace(seg.ClientID)
			}
			if label == "" {
				label = seg.Name
			}
			key = "unmanaged|" + label
			group = groups[key]
			if group == nil {
				group = &inventoryGroup{Pool: p.name, Label: label}
				groups[key] = group
			}
		}
		group.Segments = append(group.Segments, segment)
		group.CapacityBytes += seg.AllocatorCapacityBytes
		group.UsedBytes += seg.AllocatorUsedBytes
	}
	result := make([]inventoryGroup, 0, len(groups))
	for _, group := range groups {
		sort.Slice(group.Segments, func(i, j int) bool { return group.Segments[i].Name < group.Segments[j].Name })
		result = append(result, *group)
	}
	return out, result
}
