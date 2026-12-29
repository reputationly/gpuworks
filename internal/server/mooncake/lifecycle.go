package mooncake

import (
	"context"
	"net"
	"strings"
	"time"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// nodeInfo is the node fact the controller copies when a lifecycle hook
// fires. It avoids holding a core node row across the module's own tables.
func nodeInfoFromNode(n *store.Node) nodeInfo {
	info := nodeInfo{ID: n.ID, UUID: n.UUID, Name: n.DisplayName(), Hostname: strings.TrimSpace(n.Hostname)}
	for _, raw := range []string{n.LastRemoteAddr, n.ServerDialAddress} {
		if host := hostOnly(raw); host != "" {
			info.Address = host
			break
		}
	}
	return info
}

func infoFromTask(t task) nodeInfo {
	return nodeInfo{ID: t.NodeID, UUID: t.NodeUUID, Name: t.NodeName, Address: t.NodeAddress, Hostname: t.NodeHostname}
}

// hostOnly reduces an observed "host:port", "[v6]:port", or bare host to a
// lowercase host without a zone. Empty means no usable host.
func hostOnly(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		raw = host
	} else if strings.HasPrefix(raw, "[") && strings.HasSuffix(raw, "]") {
		raw = strings.Trim(raw, "[]")
	}
	if i := strings.LastIndex(raw, "%"); i >= 0 {
		raw = raw[:i]
	}
	return strings.ToLower(strings.TrimSpace(strings.Trim(raw, "[]")))
}

// nodeAddresses are the names a segment's te_endpoint host may use for this
// node. A static mapping in the pool config is the fallback when none match.
func nodeAddresses(info nodeInfo) map[string]bool {
	out := map[string]bool{}
	for _, value := range []string{info.Address, info.Hostname, info.Name} {
		if host := hostOnly(value); host != "" {
			out[host] = true
		}
	}
	return out
}

// NodeSchedulingChanged follows GPUWorks node scheduling. Draining asks for
// Mooncake maintenance; making the node schedulable asks for restoration.
// Cordon does nothing to Mooncake, as it only stops new GPUWorks replicas.
// This hook never waits for the master: the persisted task and the reconcile
// loop do the network work.
func (m *Module) NodeSchedulingChanged(_ context.Context, node *store.Node, actor string) {
	if !m.enabled() || node == nil {
		return
	}
	info := nodeInfoFromNode(node)
	m.rememberNode(info)
	unlock := m.locks.lock(node.UUID)
	defer unlock()
	now := m.now().UTC()
	switch node.Scheduling {
	case store.NodeDraining:
		m.startMaintenanceLocked(node, actor, now)
	case store.NodeSchedulable:
		m.startRestoreLocked(node.UUID, actor, now)
	}
	m.signal()
}

func (m *Module) startMaintenanceLocked(node *store.Node, actor string, now time.Time) {
	info := nodeInfoFromNode(node)
	for _, p := range m.cfg.pools {
		if p.protects(info) {
			continue
		}
		t, created, err := m.repo.ensureTask(info, p.name, actor, now)
		if err != nil {
			m.log.Warn("mooncake: could not record node maintenance", "node_uuid", node.UUID, "pool", p.name, "err", err)
			continue
		}
		if created {
			m.log.Info("mooncake maintenance requested", "node_uuid", node.UUID, "pool", p.name)
			continue
		}
		if t.Phase != phaseRestoring {
			continue
		}
		// The node was returning to service and is being drained again
		// before restoration finished: start a fresh drain generation.
		t.Phase = phaseDraining
		t.JobID = ""
		t.LastError = ""
		t.Actor = actor
		t.JobStartedAt = nil
		resetJobProgress(&t)
		for i := range t.Segments {
			t.Segments[i].Drained = false
			t.Segments[i].JobID = ""
		}
		if err := m.repo.saveTask(t, "maintenance_resumed", "node drain requested again before restoration completed", now); err != nil {
			m.log.Warn("mooncake: could not resume node maintenance", "node_uuid", node.UUID, "pool", p.name, "err", err)
			continue
		}
		m.log.Info("mooncake maintenance resumed", "node_uuid", node.UUID, "pool", p.name)
	}
}

func (m *Module) startRestoreLocked(nodeUUID, actor string, now time.Time) {
	tasks, err := m.repo.tasksForNode(nodeUUID)
	if err != nil {
		m.log.Warn("mooncake: could not read maintenance tasks for restore", "node_uuid", nodeUUID, "err", err)
		return
	}
	for _, t := range tasks {
		if t.Phase == phaseRestoring {
			continue
		}
		t.Phase = phaseRestoring
		t.LastError = ""
		if actor != "" {
			t.Actor = actor
		}
		if err := m.repo.saveTask(t, "restore_requested", "node scheduling restored", now); err != nil {
			m.log.Warn("mooncake: could not record segment restore", "node_uuid", nodeUUID, "pool", t.PoolName, "err", err)
			continue
		}
		m.log.Info("mooncake restore requested", "node_uuid", nodeUUID, "pool", t.PoolName)
	}
}

// NodeDeleted drops a deleted GPUWorks node's maintenance rows. Existing
// event history stays, with one node_removed event per pool.
func (m *Module) NodeDeleted(_ context.Context, nodeUUID, actor string) {
	if !m.enabled() || nodeUUID == "" {
		return
	}
	unlock := m.locks.lock(nodeUUID)
	defer unlock()
	m.forgetNode(nodeUUID)
	removed, err := m.repo.deleteTasksForNode(nodeUUID, actor, "node removed from GPUWorks", m.now().UTC())
	if err != nil {
		m.log.Warn("mooncake: could not remove maintenance records for deleted node", "node_uuid", nodeUUID, "err", err)
		return
	}
	if removed > 0 {
		m.log.Info("mooncake maintenance records removed with node", "node_uuid", nodeUUID, "tasks", removed)
	}
}

// AllowNodeStop is the node deletion gate. It is called for every GPUWorks
// node deletion, including force removal; force only skips the SSH agent
// uninstall, never the Mooncake drain requirement.
func (m *Module) AllowNodeStop(ctx context.Context, node *store.Node, actor string) error {
	if !m.enabled() {
		return nil
	}
	return m.checkNodeStop(ctx, node, actor)
}

func (m *Module) nodeProtected(nodeUUID string) bool {
	for _, p := range m.cfg.pools {
		if p.protected[nodeUUID] {
			return true
		}
	}
	m.nodeMu.Lock()
	info, known := m.nodes[nodeUUID]
	m.nodeMu.Unlock()
	if !known {
		return false
	}
	for _, p := range m.cfg.pools {
		if p.protects(info) {
			return true
		}
	}
	return false
}
