package mooncake

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func statusOf(t *testing.T, m *Module, query string) statusResponse {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/x/mooncake/status"+query, nil)
	rec := httptest.NewRecorder()
	m.statusRoute().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status route = %d: %s", rec.Code, rec.Body.String())
	}
	var out statusResponse
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestInventoryTotalsAndNodeLocalGroups(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 8<<30, 2<<30)
	f.addSegment("seg-b", "192.0.2.10:50053", 4<<30, 1<<30)
	f.addSegment("seg-unmanaged", "198.51.100.20:50052", 2<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{
			ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10", Hostname: "node-a.example",
		}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if len(got.Pools) != 1 {
		t.Fatalf("pools = %+v", got.Pools)
	}
	pool := got.Pools[0]
	if !pool.Reachable || pool.SegmentCount != 3 || pool.MappedSegments != 2 || pool.UnmappedSegments != 1 ||
		pool.ExternalSegments != 0 || pool.CapacityBytes != 14<<30 || pool.AllocatableBytes != 14<<30 ||
		pool.UsedBytes != 4<<30 || pool.FreeBytes != 10<<30 || pool.InventoryStale {
		t.Fatalf("pool totals = %+v", pool)
	}
	if got.InventoryRefreshedAt == nil || got.InventoryRefreshedAt.IsZero() {
		t.Fatal("inventory refresh time is missing")
	}
	if len(got.Inventory) != 2 {
		t.Fatalf("inventory groups = %+v", got.Inventory)
	}
	managed, unknown := got.Inventory[0], got.Inventory[1]
	if !managed.Managed || managed.Kind != string(ownedByNode) || managed.NodeUUID != "node-a" || managed.SegmentCount != 2 ||
		managed.CapacityBytes != 12<<30 || managed.AllocatableBytes != 12<<30 || managed.UsedBytes != 3<<30 {
		t.Fatalf("managed group = %+v", managed)
	}
	if unknown.Managed || unknown.Kind != string(unknownOwner) || unknown.Label != "seg-unmanaged" ||
		unknown.SegmentCount != 1 || unknown.CapacityBytes != 2<<30 || unknown.UsedBytes != 1<<30 ||
		unknown.Reason == "" {
		t.Fatalf("unknown group = %+v", unknown)
	}

	filtered := statusOf(t, m, "?node=node-a")
	if len(filtered.Inventory) != 1 || filtered.Inventory[0].NodeUUID != "node-a" {
		t.Fatalf("filtered inventory = %+v", filtered.Inventory)
	}
	if filtered.NodeProtected == nil || *filtered.NodeProtected {
		t.Fatalf("node_protected = %v", filtered.NodeProtected)
	}
}

func TestInventoryUsesStaticNodeMappingFirst(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-static", "198.51.100.77:50052", 3<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{{Node: "node-b", Segments: []string{"seg-static"}}}
	})
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{
			ID: 2, UUID: "node-b", Name: "node-b", Address: "192.0.2.11", Hostname: "node-b.example",
		}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if len(got.Inventory) != 1 || got.Inventory[0].NodeUUID != "node-b" || got.Inventory[0].CapacityBytes != 3<<30 {
		t.Fatalf("static inventory groups = %+v", got.Inventory)
	}
	if got.Pools[0].UnmappedSegments != 0 || got.Pools[0].MappedSegments != 1 {
		t.Fatalf("static mapping pool counts = %+v", got.Pools[0])
	}
}

func TestInventoryMarksAmbiguousAddressUnknown(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 3<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, nil)
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{
			{ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10"},
			{ID: 2, UUID: "node-b", Name: "node-b", Address: "192.0.2.10"},
		}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if got.Pools[0].MappedSegments != 0 || got.Pools[0].UnmappedSegments != 1 {
		t.Fatalf("ambiguous pool counts = %+v", got.Pools[0])
	}
	if len(got.Inventory) != 1 || got.Inventory[0].Kind != string(unknownOwner) || got.Inventory[0].Reason == "" {
		t.Fatalf("ambiguous inventory = %+v", got.Inventory)
	}
}

func TestInventoryKeepsRegisteredCapacityForNonOKSegments(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 8<<30, 2<<30)
	f.setSegmentStatus("seg-a", segmentDraining)
	m, _ := newTestModule(t, f.server.URL, nil)
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10"}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	pool := got.Pools[0]
	if pool.CapacityBytes != 8<<30 || pool.AllocatableBytes != 0 || pool.UsedBytes != 0 || pool.FreeBytes != 0 {
		t.Fatalf("draining pool capacity = %+v", pool)
	}
	if len(got.Inventory) != 1 || got.Inventory[0].CapacityBytes != 8<<30 ||
		got.Inventory[0].AllocatableBytes != 0 || got.Inventory[0].Segments[0].Status != segmentDraining {
		t.Fatalf("draining inventory = %+v", got.Inventory)
	}
}

func TestInventoryPreservesLastGoodPoolOnFailure(t *testing.T) {
	f1 := newFakeMaster(t)
	f1.addSegment("seg-a", "192.0.2.10:50052", 8<<30, 2<<30)
	f2 := newFakeMaster(t)
	f2.addSegment("seg-b", "192.0.2.11:50052", 4<<30, 1<<30)
	m, _ := newTestModule(t, f1.server.URL, func(cfg *Config) {
		cfg.Pools = []PoolConfig{
			{Name: "primary", MasterURL: f1.server.URL, Timeout: "2s", DrainTimeout: "10m"},
			{Name: "secondary", MasterURL: f2.server.URL, Timeout: "2s", DrainTimeout: "10m"},
		}
	})
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{
			{ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10"},
			{ID: 2, UUID: "node-b", Name: "node-b", Address: "192.0.2.11"},
		}, nil
	}
	m.refreshInventories(context.Background())
	first := statusOf(t, m, "")
	if len(first.Pools) != 2 || first.Pools[0].CapacityBytes != 8<<30 || first.Pools[1].CapacityBytes != 4<<30 {
		t.Fatalf("initial pools = %+v", first.Pools)
	}

	// The healthy pool gains a segment while the other becomes unreachable.
	f1.addSegment("seg-c", "192.0.2.10:50053", 2<<30, 0)
	f2.setDown(true)
	m.refreshInventories(context.Background())
	second := statusOf(t, m, "")
	primary, secondary := second.Pools[0], second.Pools[1]
	if primary.CapacityBytes != 10<<30 || primary.InventoryStale || primary.Reachable != true {
		t.Fatalf("healthy pool = %+v", primary)
	}
	if secondary.CapacityBytes != 4<<30 || !secondary.InventoryStale || secondary.InventoryUpdatedAt.IsZero() {
		t.Fatalf("unavailable pool lost last-good data: %+v", secondary)
	}
	if !secondary.Checked || secondary.Reachable {
		t.Fatalf("unavailable pool health = %+v", secondary)
	}
}

func TestForeignSegmentsAreDeclaredExternalAndDoNotNeedOwners(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-foreign", "198.51.100.20:50052", 2<<30, 1<<30)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].ForeignSegments = []string{"seg-foreign"}
	})
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10"}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if got.Pools[0].UnmappedSegments != 0 || got.Pools[0].ExternalSegments != 1 || got.Pools[0].MappedSegments != 0 {
		t.Fatalf("foreign pool counts = %+v", got.Pools[0])
	}
	if len(got.Inventory) != 1 || !got.Inventory[0].External || got.Inventory[0].Kind != string(declaredForeign) {
		t.Fatalf("foreign inventory = %+v", got.Inventory)
	}
}

func TestHostAliasTracksSegmentWhenClientPortChanges(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("storage-a:13614", "storage-a:13614", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{{Node: "node-a", Hosts: []string{"storage-a"}}}
	})
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10", Hostname: "node-a.example"}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if got.Pools[0].MappedSegments != 1 || got.Pools[0].UnmappedSegments != 0 || len(got.Inventory) != 1 ||
		got.Inventory[0].NodeUUID != "node-a" || got.Inventory[0].Kind != string(ownedByNode) {
		t.Fatalf("first random-port inventory = %+v / %+v", got.Pools[0], got.Inventory)
	}

	f.removeSegment("storage-a:13614")
	f.addSegment("storage-a:12339", "storage-a:12339", 4<<30, 0)
	m.refreshInventories(context.Background())
	got = statusOf(t, m, "")
	if got.Pools[0].MappedSegments != 1 || got.Pools[0].UnmappedSegments != 0 || len(got.Inventory) != 1 ||
		got.Inventory[0].NodeUUID != "node-a" || got.Inventory[0].Segments[0].Name != "storage-a:12339" {
		t.Fatalf("inventory after client port changed = %+v / %+v", got.Pools[0], got.Inventory)
	}
}

func TestStaticSegmentAndHostAliasConflictIsUnknown(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-x", "storage-a:12339", 4<<30, 0)
	m, _ := newTestModule(t, f.server.URL, func(cfg *Config) {
		cfg.Pools[0].NodeSegments = []NodeSegmentsEntry{
			{Node: "node-a", Hosts: []string{"storage-a"}},
			{Node: "node-b", Segments: []string{"seg-x"}},
		}
	})
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{
			{ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10"},
			{ID: 2, UUID: "node-b", Name: "node-b", Address: "192.0.2.11"},
		}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	if got.Pools[0].UnmappedSegments != 1 || got.Pools[0].MappedSegments != 0 {
		t.Fatalf("conflicting static ownership pool counts = %+v", got.Pools[0])
	}
	if len(got.Inventory) != 1 || got.Inventory[0].Kind != string(unknownOwner) ||
		!got.Inventory[0].Blocking || got.Inventory[0].Reason == "" {
		t.Fatalf("conflicting static ownership inventory = %+v", got.Inventory)
	}
}

func TestInventoryDistinguishesDrainedUnknownFromBlockingUnknown(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-orphan", "198.51.100.20:50052", 4<<30, 0)
	f.setSegmentStatus("seg-orphan", segmentDrained)
	m, _ := newTestModule(t, f.server.URL, nil)
	m.nodeFacts = func(context.Context) ([]nodeInfo, error) {
		return []nodeInfo{{ID: 1, UUID: "node-a", Name: "node-a", Address: "192.0.2.10"}}, nil
	}
	m.refreshInventories(context.Background())
	got := statusOf(t, m, "")
	pool := got.Pools[0]
	if pool.UnmappedSegments != 0 || pool.DrainedUnknownSegments != 1 || pool.MappedSegments != 0 ||
		pool.SegmentCount != 1 || pool.CapacityBytes != 4<<30 || pool.AllocatableBytes != 0 {
		t.Fatalf("drained-unknown pool counts = %+v", pool)
	}
	if len(got.Inventory) != 1 || got.Inventory[0].Kind != string(unknownOwner) ||
		got.Inventory[0].Blocking || got.Inventory[0].Segments[0].Status != segmentDrained {
		t.Fatalf("drained-unknown inventory = %+v", got.Inventory)
	}
}
