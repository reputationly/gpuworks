package mooncake

import (
	"context"
	"net"
	"strings"

	"gpuworks.ai/gpuworks/internal/server/deployment"
	"gpuworks.ai/gpuworks/internal/server/store"
)

// nodeInfo is the node fact the controller copies when a lifecycle hook
// fires. It avoids holding a core node row across the module's own tables.
func nodeInfoFromNode(n *store.Node) nodeInfo {
	info := nodeInfo{
		ID: n.ID, UUID: n.UUID, Name: n.DisplayName(), Hostname: strings.TrimSpace(n.Hostname),
		Scheduling: n.Scheduling,
	}
	for _, raw := range []string{n.LastRemoteAddr, n.ServerDialAddress} {
		if host := hostOnly(raw); host != "" {
			info.Addresses = appendUniqueString(info.Addresses, host)
			if info.Address == "" {
				info.Address = host
			}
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
// node. Every observed control-plane address is included, not only the first.
func nodeAddresses(info nodeInfo) map[string]bool {
	out := map[string]bool{}
	values := append([]string{info.Address, info.Hostname, info.Name}, info.Addresses...)
	for _, value := range values {
		if host := hostOnly(value); host != "" {
			out[host] = true
		}
	}
	return out
}

// NodeSchedulingChanged does not write maintenance rows or take the reconcile
// lock. It only remembers who asked and wakes the controller, which reads the
// already-persisted node scheduling state on its next pass. A scheduling
// request therefore never waits for a Mooncake master call.
func (m *Module) NodeSchedulingChanged(_ context.Context, node *store.Node, actor string) {
	if !m.enabled() || node == nil {
		return
	}
	m.rememberNode(nodeInfoFromNode(node))
	m.rememberActor(node.UUID, actor)
	m.signal()
}

// NodeDeleted drops a deleted GPUWorks node's maintenance rows. Existing
// event history stays, with one node_removed event per pool. The row deletes
// are conditional/transactional, so this observer does not need the network
// reconcile lock; a concurrent stale save sees the row is gone.
func (m *Module) NodeDeleted(_ context.Context, nodeUUID, actor string) {
	if !m.enabled() || nodeUUID == "" {
		return
	}
	m.forgetNode(nodeUUID)
	m.forgetActor(nodeUUID)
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
	return m.AllowNodeStopRequest(ctx, node, actor, deployment.NodeStopRequest{})
}

// AllowNodeStopRequest is the request-aware form of the stop gate. The
// generic AllowNodeStop remains for callers that do not distinguish force
// deletion from a cloud stop.
func (m *Module) AllowNodeStopRequest(ctx context.Context, node *store.Node, actor string, req deployment.NodeStopRequest) error {
	if !m.enabled() {
		return nil
	}
	return m.checkNodeStop(ctx, node, actor, req)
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
