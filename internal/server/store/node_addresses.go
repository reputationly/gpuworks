package store

import "context"

// NodeAddress is the address view of a node for a compiled extension:
// identifiers, display fields and the control-plane observed addresses that
// an external service's endpoint may name. It never carries credentials.
//
// Ownership: platform.
type NodeAddress struct {
	ID                uint
	UUID              string
	Name              string
	Hostname          string
	LastRemoteAddr    string
	ServerDialAddress string
	// Scheduling is the node's operator scheduling state (schedulable, cordoned,
	// draining). A compiled module computes desired maintenance from it.
	Scheduling NodeScheduling
}

// NodeAddresses reads every node's current address facts in id order, in one
// read-pool query. A module uses it to map external endpoints (for example a
// segment's te_endpoint) back to GPUWorks nodes; it is not the list view and
// carries no tokens or SSH credentials.
func (s *Store) NodeAddresses(ctx context.Context) ([]NodeAddress, error) {
	var out []NodeAddress
	err := s.reader().WithContext(ctx).Raw(
		`SELECT id, uuid, name, hostname, last_remote_addr, server_dial_address, scheduling FROM nodes ORDER BY id`,
	).Scan(&out).Error
	return out, err
}
