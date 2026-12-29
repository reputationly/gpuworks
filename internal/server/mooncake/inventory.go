package mooncake

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// poolRead is one pool's listing and ownership resolution for a single
// reconcile or gate pass. One listing is fetched per pool and reused by every
// task of that pool and by the inventory snapshot.
type poolRead struct {
	Pool      *pool
	Segments  []Segment
	Ownership ownershipResolution
	Err       error
	At        time.Time
}

func (m *Module) readPools(ctx context.Context, nodes []nodeInfo) []poolRead {
	reads := make([]poolRead, 0, len(m.cfg.pools))
	for _, p := range m.cfg.pools {
		read := poolRead{Pool: p, At: m.now().UTC()}
		if ctx.Err() == nil {
			read.Segments, read.Err = m.segments(ctx, p)
			if read.Err == nil {
				read.Ownership = resolveOwnership(p, read.Segments, nodes)
			}
		} else {
			read.Err = ctx.Err()
		}
		reads = append(reads, read)
	}
	return reads
}

// inventorySnapshot is the controller's last known view of every enabled
// pool's segments. A pool that cannot be read keeps its last good figures and
// is marked stale; it is never silently removed because another pool
// succeeded.
type inventorySnapshot struct {
	RefreshedAt time.Time
	Pools       map[string]inventoryPool
	Groups      []inventoryGroup
}

type inventoryPool struct {
	SegmentCount           int
	MappedSegments         int
	UnmappedSegments       int
	DrainedUnknownSegments int
	ExternalSegments       int
	CapacityBytes          int64
	AllocatableBytes       int64
	UsedBytes              int64
	RefreshedAt            time.Time
	Stale                  bool
}

type inventoryGroup struct {
	Pool             string
	NodeUUID         string
	NodeName         string
	Label            string
	Kind             segmentClass
	Reason           string
	Managed          bool
	External         bool
	Blocking         bool
	Protected        bool
	Segments         []inventorySegment
	CapacityBytes    int64
	AllocatableBytes int64
	UsedBytes        int64
}

type inventorySegment struct {
	Name             string
	Status           string
	Kind             segmentClass
	Reason           string
	CapacityBytes    int64
	AllocatableBytes int64
	UsedBytes        int64
	ClientID         string
	EndpointHost     string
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
	info := nodeInfo{
		ID: a.ID, UUID: a.UUID, Name: name, Hostname: strings.TrimSpace(a.Hostname),
		Scheduling: a.Scheduling,
	}
	for _, raw := range []string{a.LastRemoteAddr, a.ServerDialAddress} {
		if host := hostOnly(raw); host != "" {
			info.Addresses = appendUniqueString(info.Addresses, host)
			if info.Address == "" {
				info.Address = host
			}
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

// refreshInventories is the read-only entry used by tests and callers that
// do not already have a tick's per-pool listings.
func (m *Module) refreshInventories(ctx context.Context) {
	if m.cfg == nil || m.host == nil && m.nodeFacts == nil {
		return
	}
	nodes, err := m.nodeInfos(ctx)
	if err != nil {
		m.log.Warn("mooncake inventory could not read node addresses", "err", err)
		return
	}
	m.refreshInventoriesFrom(m.readPools(ctx, nodes))
}

// refreshInventoriesFrom merges one tick's reads into the snapshot. Failed
// pools keep their previous entries and groups and are marked stale. A newly
// failed pool with no previous data has no figures, not zero figures.
func (m *Module) refreshInventoriesFrom(reads []poolRead) {
	m.inventoryMu.RLock()
	old := m.inventory
	m.inventoryMu.RUnlock()
	now := m.now().UTC()
	snapshot := &inventorySnapshot{Pools: map[string]inventoryPool{}}
	if old != nil {
		snapshot.RefreshedAt = old.RefreshedAt
	}
	anyFresh := false
	for _, read := range reads {
		p := read.Pool
		if read.Err != nil {
			if previous, ok := oldPool(old, p.name); ok {
				previous.Stale = true
				snapshot.Pools[p.name] = previous
				snapshot.Groups = append(snapshot.Groups, oldGroups(old, p.name)...)
			} else {
				snapshot.Pools[p.name] = inventoryPool{Stale: true}
			}
			continue
		}
		poolView, groups := inventoryForPool(p, read.Ownership, now)
		snapshot.Pools[p.name] = poolView
		snapshot.Groups = append(snapshot.Groups, groups...)
		anyFresh = true
	}
	if anyFresh {
		snapshot.RefreshedAt = now
	}
	sortInventoryGroups(snapshot.Groups)
	m.inventoryMu.Lock()
	m.inventory = snapshot
	m.inventoryMu.Unlock()
}

func oldPool(snapshot *inventorySnapshot, name string) (inventoryPool, bool) {
	if snapshot == nil {
		return inventoryPool{}, false
	}
	poolView, ok := snapshot.Pools[name]
	return poolView, ok
}

func oldGroups(snapshot *inventorySnapshot, poolName string) []inventoryGroup {
	if snapshot == nil {
		return nil
	}
	out := make([]inventoryGroup, 0)
	for _, group := range snapshot.Groups {
		if group.Pool == poolName {
			out = append(out, group)
		}
	}
	return out
}

func sortInventoryGroups(groups []inventoryGroup) {
	sort.SliceStable(groups, func(i, j int) bool {
		left, right := groups[i], groups[j]
		if left.Pool != right.Pool {
			return left.Pool < right.Pool
		}
		if left.Kind != right.Kind {
			return groupClassRank(left.Kind) < groupClassRank(right.Kind)
		}
		if left.NodeName != right.NodeName {
			return left.NodeName < right.NodeName
		}
		return left.Label < right.Label
	})
}

func groupClassRank(class segmentClass) int {
	switch class {
	case ownedByNode:
		return 0
	case declaredForeign:
		return 1
	default:
		return 2
	}
}

func (m *Module) inventorySnapshot() *inventorySnapshot {
	m.inventoryMu.RLock()
	defer m.inventoryMu.RUnlock()
	return m.inventory
}

// inventoryForPool turns one resolved listing into registered capacity,
// allocatable capacity, and node-local groups. Registered capacity comes
// from size_bytes and survives draining; allocator figures exist only while
// the master keeps an allocator for the segment.
func inventoryForPool(p *pool, ownership ownershipResolution, now time.Time) (inventoryPool, []inventoryGroup) {
	out := inventoryPool{RefreshedAt: now}
	groups := map[string]*inventoryGroup{}
	for _, resolved := range ownership.Ordered {
		segment := resolved.Segment
		out.SegmentCount++
		out.CapacityBytes += segment.SizeBytes
		out.AllocatableBytes += segment.AllocatorCapacityBytes
		out.UsedBytes += segment.AllocatorUsedBytes
		item := inventorySegment{
			Name: segment.Name, Status: segment.Status, Kind: resolved.Class, Reason: resolved.Reason,
			CapacityBytes: segment.SizeBytes, AllocatableBytes: segment.AllocatorCapacityBytes,
			UsedBytes: segment.AllocatorUsedBytes, ClientID: segment.ClientID, EndpointHost: hostOnly(segment.TEEndpoint),
		}
		var key string
		switch resolved.Class {
		case ownedByNode:
			out.MappedSegments++
			key = "owned|" + resolved.NodeUUID
			if groups[key] == nil {
				groups[key] = &inventoryGroup{
					Pool: p.name, NodeUUID: resolved.NodeUUID, NodeName: resolved.NodeName,
					Kind: ownedByNode, Managed: true, Protected: resolved.Protected,
				}
			}
		case declaredForeign:
			out.ExternalSegments++
			key = "external|" + segment.Name
			groups[key] = &inventoryGroup{
				Pool: p.name, Label: segment.Name, Kind: declaredForeign, External: true,
				Reason: "declared in foreign_segments",
			}
		default:
			blocking := listingStatusName(segment.Status) != segmentDrained
			if blocking {
				out.UnmappedSegments++
			} else {
				out.DrainedUnknownSegments++
			}
			key = "unknown|" + segment.Name
			groups[key] = &inventoryGroup{
				Pool: p.name, Label: segment.Name, Kind: unknownOwner, Reason: resolved.Reason, Blocking: blocking,
			}
		}
		group := groups[key]
		group.Segments = append(group.Segments, item)
		group.CapacityBytes += segment.SizeBytes
		group.AllocatableBytes += segment.AllocatorCapacityBytes
		group.UsedBytes += segment.AllocatorUsedBytes
	}
	result := make([]inventoryGroup, 0, len(groups))
	for _, group := range groups {
		sort.Slice(group.Segments, func(i, j int) bool { return group.Segments[i].Name < group.Segments[j].Name })
		result = append(result, *group)
	}
	return out, result
}
