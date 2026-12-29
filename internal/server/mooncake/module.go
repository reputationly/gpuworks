package mooncake

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"gpuworks.ai/gpuworks/internal/server/api"
	"gpuworks.ai/gpuworks/internal/server/app"
	"gpuworks.ai/gpuworks/internal/server/store"
)

// Module is the Mooncake node-governance extension. New compiles it into a
// separately built or fork server; server.yaml extensions.mooncake turns it
// on. With no section, or mode off, it registers no API, no worker work and
// no gate.
type Module struct {
	log         *slog.Logger
	host        *app.Host
	repo        *repository
	cfg         *compiledConfig
	kick        chan struct{}
	locks       nodeLocks
	now         func() time.Time
	mounted     bool
	healthMu    sync.Mutex
	health      map[string]poolHealth
	nodeMu      sync.Mutex
	nodes       map[string]nodeInfo
	actorMu     sync.Mutex
	actors      map[string]string
	nodeFacts   func(context.Context) ([]nodeInfo, error)
	inventoryMu sync.RWMutex
	inventory   *inventorySnapshot
}

// New returns the module with its default (off) configuration. The server
// decodes extensions.mooncake into it during Init.
func New() *Module {
	return &Module{
		kick: make(chan struct{}, 1), now: func() time.Time { return time.Now().UTC() },
		health: map[string]poolHealth{},
		actors: map[string]string{},
	}
}

// Name is the module's stable id, server.yaml section and migration
// namespace.
func (m *Module) Name() string { return moduleName }

// Migrations owns the module's tables.
func (m *Module) Migrations() store.MigrationSet { return Migrations() }

// Init decodes the module's configuration and mounts its API when the module
// is enabled. A malformed configuration fails server startup instead of
// being ignored.
func (m *Module) Init(_ context.Context, h *app.Host) error {
	m.host = h
	m.log = h.Log()
	if m.kick == nil {
		m.kick = make(chan struct{}, 1)
	}
	if m.now == nil {
		m.now = func() time.Time { return time.Now().UTC() }
	}
	if m.health == nil {
		m.health = map[string]poolHealth{}
	}
	if m.nodes == nil {
		m.nodes = map[string]nodeInfo{}
	}
	if m.actors == nil {
		m.actors = map[string]string{}
	}
	cfg := defaultConfig()
	if err := h.Section(&cfg); err != nil {
		return err
	}
	compiled, err := compileConfig(cfg)
	if err != nil {
		return err
	}
	m.cfg = compiled
	if compiled.mode == ModeOff {
		return nil
	}
	if h.Tables() == nil {
		return fmt.Errorf("tables are unavailable; the module needs its migration set")
	}
	m.repo = newRepository(h.Tables())
	m.mounted = true
	h.MountAPI(m)
	m.log.Info("mooncake node governance enabled", "pools", len(compiled.pools), "mode", compiled.mode)
	return nil
}

// Placement runs the reconcile loop in the leader's term, alongside the
// other control-plane writers. A single server runs it in its only term.
func (m *Module) Placement() (app.ServicePlacement, string) { return app.OnLeader, "" }

// Handover resumes from the persisted maintenance rows: every task records
// its desired phase and, when it owns one, the last drain job id. A term
// ended mid-drain therefore continues to query the same job and to reapply
// the desired segment states.
func (m *Module) Handover() app.ServiceHandover {
	return app.Resumes("maintenance rows and segment drain states are read back from the module's tables and reconciled against the master; a task that owned a drain job keeps its job id and is queried again")
}

// Run reconciles persisted maintenance until ctx ends. Node scheduling
// changes and stop-gate checks wake it immediately; a ticker re-applies
// desired state after a master restart or a transient failure.
func (m *Module) Run(ctx context.Context) error {
	if m.cfg == nil || m.cfg.mode != ModeEnforce || m.repo == nil {
		<-ctx.Done()
		return nil
	}
	m.signal()
	ticker := time.NewTicker(m.cfg.reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-m.kick:
			m.reconcileAll(ctx)
		case <-ticker.C:
			m.reconcileAll(ctx)
		}
	}
}

func (m *Module) signal() {
	if m.kick == nil {
		return
	}
	select {
	case m.kick <- struct{}{}:
	default:
	}
}

func (m *Module) poolByName(name string) *pool {
	if m.cfg == nil {
		return nil
	}
	for _, p := range m.cfg.pools {
		if p.name == name {
			return p
		}
	}
	return nil
}

func (m *Module) enabled() bool {
	return m.mounted && m.cfg != nil && m.cfg.mode == ModeEnforce && m.repo != nil
}

type poolHealth struct {
	Reachable   bool
	LastError   string
	LastChecked time.Time
	LastOK      time.Time
}

// segments is the only read of the master's segment listing in the
// controller and gate. It records the pool's latest observed health for the
// status page without making the page query the master itself.
func (m *Module) segments(ctx context.Context, p *pool) ([]Segment, error) {
	segments, err := p.client.Segments(ctx)
	m.notePoolHealth(p.name, err)
	return segments, err
}

func (m *Module) notePoolHealth(name string, err error) {
	m.healthMu.Lock()
	defer m.healthMu.Unlock()
	now := m.now().UTC()
	h := m.health[name]
	h.LastChecked = now
	if err == nil {
		h.Reachable = true
		h.LastError = ""
		h.LastOK = now
	} else {
		h.Reachable = false
		h.LastError = err.Error()
	}
	m.health[name] = h
}

func (m *Module) rememberNode(info nodeInfo) {
	m.nodeMu.Lock()
	defer m.nodeMu.Unlock()
	if m.nodes == nil {
		m.nodes = map[string]nodeInfo{}
	}
	m.nodes[info.UUID] = info
}

func (m *Module) forgetNode(uuid string) {
	m.nodeMu.Lock()
	defer m.nodeMu.Unlock()
	delete(m.nodes, uuid)
}

func (m *Module) rememberActor(uuid, actor string) {
	if uuid == "" || actor == "" {
		return
	}
	m.actorMu.Lock()
	defer m.actorMu.Unlock()
	if m.actors == nil {
		m.actors = map[string]string{}
	}
	m.actors[uuid] = actor
}

func (m *Module) forgetActor(uuid string) {
	m.actorMu.Lock()
	defer m.actorMu.Unlock()
	delete(m.actors, uuid)
}

func (m *Module) actorFor(uuid string) string {
	m.actorMu.Lock()
	defer m.actorMu.Unlock()
	return m.actors[uuid]
}

func (m *Module) poolHealth(name string) poolHealth {
	m.healthMu.Lock()
	defer m.healthMu.Unlock()
	return m.health[name]
}

// nodeLocks serializes master-visible state-machine work per node between
// the reconcile loop, restore/retry transitions and stop-gate checks.
// Scheduling and deletion observers do not take it.
type nodeLocks struct {
	mu sync.Mutex
	by map[string]*sync.Mutex
}

func (l *nodeLocks) lock(key string) func() {
	l.mu.Lock()
	if l.by == nil {
		l.by = map[string]*sync.Mutex{}
	}
	lock, ok := l.by[key]
	if !ok {
		lock = &sync.Mutex{}
		l.by[key] = lock
	}
	l.mu.Unlock()
	lock.Lock()
	return lock.Unlock
}

// Routes mounts the module's read and retry API under /api/v1/x/mooncake/.
func (m *Module) Routes(r api.Mounter) {
	r.Handle(api.RouteSpec{
		Method: "GET", Pattern: "/x/mooncake/status", Access: api.AccessAdmin,
		Action: "mooncake.status", Community: true,
	}, m.statusRoute())
	r.Handle(api.RouteSpec{
		Method: "GET", Pattern: "/x/mooncake/events", Access: api.AccessAdmin,
		Action: "mooncake.events", Community: true,
	}, m.eventsRoute())
	r.Handle(api.RouteSpec{
		Method: "POST", Pattern: "/x/mooncake/nodes/{uuid}/retry", Access: api.AccessAdmin,
		Action: "mooncake.drain_retry", Community: true,
	}, m.retryRoute())
}
