// Package mooncake is the GPUWorks-side control plane for Mooncake Store
// segment maintenance. It watches node lifecycle intents, drains Mooncake
// segments through the master's HTTP API, and keeps node uninstall behind a
// persisted drain record. The data plane (vLLM, mooncake_client and the shared
// master/segments) is not part of this package.
package mooncake

import (
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	// moduleName is the extension's name: the server.yaml section
	// extensions.mooncake, its migration namespace and its log label.
	moduleName = "mooncake"

	// ModeOff leaves GPUWorks behaviour unchanged. It is the default.
	ModeOff = "off"
	// ModeEnforce enables the controller and the node stop gate. Only the
	// safe mode exists: segments are drained by a succeeded drain job before
	// a node can be uninstalled.
	ModeEnforce = "enforce"

	defaultReconcileInterval = 10 * time.Second
	defaultRequestTimeout    = 5 * time.Second
	defaultDrainTimeout      = 30 * time.Minute
	defaultMaxConcurrency    = 4
)

// Config is the extensions.mooncake section of server.yaml. Durations are Go
// duration strings. The zero value is off.
type Config struct {
	Mode              string       `yaml:"mode"`
	ReconcileInterval string       `yaml:"reconcile_interval"`
	Pools             []PoolConfig `yaml:"pools"`
}

// PoolConfig describes one Mooncake master and the nodes it may govern. A
// segment belongs to a GPUWorks node only when the node is mapped statically
// below, or when its endpoint host matches exactly one GPUWorks node and the
// pool does not declare it foreign. Unmatched, ambiguous and conflicting
// segments are unknown: they are shown, never operated on, and block node
// removal while governance is enforced.
type PoolConfig struct {
	Name           string              `yaml:"name"`
	MasterURL      string              `yaml:"master_url"`
	Timeout        string              `yaml:"timeout"`
	DrainTimeout   string              `yaml:"drain_timeout"`
	MaxConcurrency int                 `yaml:"max_concurrency"`
	TargetSegments []string            `yaml:"target_segments"`
	ProtectedNodes []string            `yaml:"protected_nodes"`
	NodeSegments   []NodeSegmentsEntry `yaml:"node_segments"`
	// ForeignSegments are segment names this pool explicitly declares as not
	// governed by GPUWorks (another tenant or client). They are shown as
	// declared external, are never drained, and do not block node removal.
	ForeignSegments []string `yaml:"foreign_segments"`
}

// NodeSegmentsEntry declares segment ownership for a node. A static mapping
// wins over te_endpoint address matching, including for a segment whose
// endpoint happens to match another node. Segments are exact names; Hosts
// match the te_endpoint host without its (possibly random) port. At least one
// of the two must be present.
type NodeSegmentsEntry struct {
	Node     string   `yaml:"node"`
	Segments []string `yaml:"segments"`
	Hosts    []string `yaml:"hosts"`
}

type compiledConfig struct {
	mode              string
	reconcileInterval time.Duration
	pools             []*pool
}

type pool struct {
	name            string
	masterURL       *url.URL
	client          *masterClient
	drainTimeout    time.Duration
	maxConcurrency  int
	targetSegments  []string
	protected       map[string]bool
	nodeSegments    map[string][]string
	nodeHosts       map[string][]string
	foreignSegments []string
	foreign         map[string]bool
}

func defaultConfig() Config {
	return Config{Mode: ModeOff, ReconcileInterval: defaultReconcileInterval.String()}
}

func compileConfig(cfg Config) (*compiledConfig, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = ModeOff
	}
	if mode != ModeOff && mode != ModeEnforce {
		return nil, fmt.Errorf("mode %q must be %q or %q", cfg.Mode, ModeOff, ModeEnforce)
	}
	out := &compiledConfig{mode: mode, reconcileInterval: defaultReconcileInterval}
	if strings.TrimSpace(cfg.ReconcileInterval) != "" {
		d, err := time.ParseDuration(cfg.ReconcileInterval)
		if err != nil {
			return nil, fmt.Errorf("reconcile_interval %q: %w", cfg.ReconcileInterval, err)
		}
		if d < time.Second || d > 5*time.Minute {
			return nil, fmt.Errorf("reconcile_interval %s must be between 1s and 5m", d)
		}
		out.reconcileInterval = d
	}
	if mode == ModeOff {
		return out, nil
	}
	if len(cfg.Pools) == 0 {
		return nil, fmt.Errorf("mode %q requires at least one pool", mode)
	}
	names := map[string]bool{}
	for i, pc := range cfg.Pools {
		p, err := compilePool(pc)
		if err != nil {
			return nil, fmt.Errorf("pools[%d]: %w", i, err)
		}
		if names[p.name] {
			return nil, fmt.Errorf("pools[%d]: duplicate pool name %q", i, p.name)
		}
		names[p.name] = true
		out.pools = append(out.pools, p)
	}
	return out, nil
}

func compilePool(pc PoolConfig) (*pool, error) {
	name := strings.TrimSpace(pc.Name)
	if name == "" {
		return nil, fmt.Errorf("name is required")
	}
	if len(name) > 64 {
		return nil, fmt.Errorf("name %q is too long", name)
	}
	base, err := parseMasterURL(pc.MasterURL)
	if err != nil {
		return nil, err
	}
	timeout := defaultRequestTimeout
	if strings.TrimSpace(pc.Timeout) != "" {
		timeout, err = time.ParseDuration(pc.Timeout)
		if err != nil {
			return nil, fmt.Errorf("timeout %q: %w", pc.Timeout, err)
		}
		if timeout < 500*time.Millisecond || timeout > 2*time.Minute {
			return nil, fmt.Errorf("timeout %s must be between 500ms and 2m", timeout)
		}
	}
	drainTimeout := defaultDrainTimeout
	if strings.TrimSpace(pc.DrainTimeout) != "" {
		drainTimeout, err = time.ParseDuration(pc.DrainTimeout)
		if err != nil {
			return nil, fmt.Errorf("drain_timeout %q: %w", pc.DrainTimeout, err)
		}
		if drainTimeout < time.Second || drainTimeout > 24*time.Hour {
			return nil, fmt.Errorf("drain_timeout %s must be between 1s and 24h", drainTimeout)
		}
	}
	concurrency := pc.MaxConcurrency
	if concurrency == 0 {
		concurrency = defaultMaxConcurrency
	}
	if concurrency < 1 || concurrency > 64 {
		return nil, fmt.Errorf("max_concurrency %d must be between 1 and 64", concurrency)
	}
	targets, err := uniqueStrings(pc.TargetSegments, "target_segments")
	if err != nil {
		return nil, err
	}
	protected := map[string]bool{}
	for _, node := range pc.ProtectedNodes {
		node = strings.TrimSpace(node)
		if node == "" {
			return nil, fmt.Errorf("protected_nodes contains an empty node id")
		}
		protected[node] = true
	}
	nodeSegments := map[string][]string{}
	nodeHosts := map[string][]string{}
	segmentNode := map[string]string{}
	hostNode := map[string]string{}
	for i, entry := range pc.NodeSegments {
		node := strings.TrimSpace(entry.Node)
		if node == "" {
			return nil, fmt.Errorf("node_segments[%d].node is required", i)
		}
		if _, exists := nodeSegments[node]; exists {
			return nil, fmt.Errorf("node_segments has two entries for node %q", node)
		}
		segments, err := uniqueStrings(entry.Segments, fmt.Sprintf("node_segments[%d].segments", i))
		if err != nil {
			return nil, err
		}
		hosts, err := uniqueHosts(entry.Hosts, fmt.Sprintf("node_segments[%d].hosts", i))
		if err != nil {
			return nil, err
		}
		if len(segments) == 0 && len(hosts) == 0 {
			return nil, fmt.Errorf("node_segments[%d] must name at least one segment or host", i)
		}
		nodeSegments[node] = segments
		nodeHosts[node] = hosts
		for _, segment := range segments {
			if other, exists := segmentNode[segment]; exists && other != node {
				return nil, fmt.Errorf("node_segments maps segment %q to both %q and %q", segment, other, node)
			}
			segmentNode[segment] = node
		}
		for _, host := range hosts {
			if other, exists := hostNode[host]; exists && other != node {
				return nil, fmt.Errorf("node_segments maps host %q to both %q and %q", host, other, node)
			}
			hostNode[host] = node
		}
	}
	foreign, err := uniqueStrings(pc.ForeignSegments, "foreign_segments")
	if err != nil {
		return nil, err
	}
	foreignSet := map[string]bool{}
	for _, segment := range foreign {
		if node, mapped := segmentNode[segment]; mapped {
			return nil, fmt.Errorf("foreign_segments declares segment %q, which node_segments maps to node %q", segment, node)
		}
		foreignSet[segment] = true
	}
	return &pool{
		name:            name,
		masterURL:       base,
		client:          newMasterClient(base, timeout),
		drainTimeout:    drainTimeout,
		maxConcurrency:  concurrency,
		targetSegments:  targets,
		protected:       protected,
		nodeSegments:    nodeSegments,
		nodeHosts:       nodeHosts,
		foreignSegments: foreign,
		foreign:         foreignSet,
	}, nil
}

// uniqueHosts normalizes configured endpoint hosts to the form used for
// te_endpoint matching: lowercase, without a port or IPv6 brackets.
func uniqueHosts(values []string, field string) ([]string, error) {
	seen := map[string]bool{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		host := hostOnly(value)
		if host == "" {
			return nil, fmt.Errorf("%s contains an empty host", field)
		}
		if seen[host] {
			return nil, fmt.Errorf("%s repeats %q", field, host)
		}
		seen[host] = true
		out = append(out, host)
	}
	return out, nil
}

// protects reports whether the node is in the explicit protected list or its
// observed address/hostname is the master URL's host. The latter is defense in
// depth for the usual case where the master runs on a GPUWorks node.
func (p *pool) protects(info nodeInfo) bool {
	if p.protected[info.UUID] {
		return true
	}
	masterHost := hostOnly(p.masterURL.Host)
	if masterHost == "" {
		return false
	}
	return nodeAddresses(info)[masterHost]
}

func parseMasterURL(raw string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("master_url is required")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("master_url %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("master_url %q must use http or https", raw)
	}
	if u.Host == "" || u.Opaque != "" {
		return nil, fmt.Errorf("master_url %q must name a host", raw)
	}
	if u.User != nil {
		return nil, fmt.Errorf("master_url must not carry credentials")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("master_url must not carry a query or fragment")
	}
	return u, nil
}

func uniqueStrings(values []string, field string) ([]string, error) {
	seen := map[string]bool{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			return nil, fmt.Errorf("%s contains an empty value", field)
		}
		if seen[value] {
			return nil, fmt.Errorf("%s repeats %q", field, value)
		}
		seen[value] = true
		out = append(out, value)
	}
	return out, nil
}
