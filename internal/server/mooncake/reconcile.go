package mooncake

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"gpuworks.ai/gpuworks/internal/server/store"
)

// reconcileAll is the controller tick. It reads nodes once, lists each pool
// once, merges that listing into the inventory, cleans rows of deleted nodes,
// and then converges each affected node under its own short operation lock.
func (m *Module) reconcileAll(ctx context.Context) {
	if !m.enabled() {
		return
	}
	nodes, err := m.nodeInfos(ctx)
	if err != nil {
		m.log.Warn("mooncake reconciliation could not read node facts", "err", err)
		return
	}
	reads := m.readPools(ctx, nodes)
	m.refreshInventoriesFrom(reads)

	tasks, err := m.repo.listTasks()
	if err != nil {
		m.log.Warn("mooncake reconciliation could not read maintenance tasks", "err", err)
		return
	}
	byUUID := make(map[string]nodeInfo, len(nodes))
	for _, node := range nodes {
		byUUID[node.UUID] = node
	}
	m.cleanupOrphanTasks(nodes, tasks)
	exclusions := newDrainTargetExclusions(nodes, tasks)

	candidates := map[string]nodeInfo{}
	for _, task := range tasks {
		if node, ok := byUUID[task.NodeUUID]; ok {
			candidates[node.UUID] = node
		}
	}
	for _, node := range nodes {
		if node.Scheduling == store.NodeDraining && hasOwnedSegments(reads, node.UUID) {
			candidates[node.UUID] = node
		}
	}
	ids := make([]string, 0, len(candidates))
	for uuid := range candidates {
		ids = append(ids, uuid)
	}
	sort.Strings(ids)
	for _, uuid := range ids {
		if ctx.Err() != nil {
			return
		}
		node := candidates[uuid]
		unlock := m.locks.lock(uuid)
		err := m.reconcileNodeLocked(ctx, node, reads, exclusions)
		unlock()
		if err != nil && !errors.Is(err, errTaskDeleted) {
			m.log.Warn("mooncake reconciliation failed", "node_uuid", uuid, "err", err)
		}
	}
}

// cleanupOrphanTasks removes maintenance rows whose GPUWorks node is gone.
// Every node the platform still has is in nodes, whether it was deleted by the
// API, a Kubernetes/Slurm sweep, or a rollback. A failed node read returns
// early in reconcileAll and therefore never removes rows.
func (m *Module) cleanupOrphanTasks(nodes []nodeInfo, tasks []task) {
	exists := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		exists[node.UUID] = true
	}
	removedFor := map[string]bool{}
	now := m.now().UTC()
	for _, task := range tasks {
		if exists[task.NodeUUID] || removedFor[task.NodeUUID] {
			continue
		}
		removedFor[task.NodeUUID] = true
		removed, err := m.repo.deleteTasksForNode(task.NodeUUID, "gpuworks", "GPUWorks node no longer exists", now)
		if err != nil {
			m.log.Warn("mooncake could not remove maintenance records of a deleted node", "node_uuid", task.NodeUUID, "err", err)
			continue
		}
		m.forgetNode(task.NodeUUID)
		m.forgetActor(task.NodeUUID)
		if removed > 0 {
			m.log.Info("mooncake maintenance records removed for a node that no longer exists", "node_uuid", task.NodeUUID, "tasks", removed)
		}
	}
}

// reconcileNodeLocked applies the node's persisted scheduling intent, then
// advances every maintenance task of that node. Scheduling changes enter this
// loop without taking this lock; only the background controller and the stop
// gate serialize here.
func (m *Module) reconcileNodeLocked(ctx context.Context, node nodeInfo, reads []poolRead, exclusions *drainTargetExclusions) error {
	tasks, err := m.repo.tasksForNode(node.UUID)
	if err != nil {
		return err
	}
	now := m.now().UTC()
	tasks, err = m.syncDesiredLocked(node, tasks, reads, now)
	if err != nil {
		return err
	}
	for i := range tasks {
		t := &tasks[i]
		p := m.poolByName(t.PoolName)
		if p == nil || p.protects(node) {
			continue
		}
		read := readForPool(reads, p.name)
		if read == nil {
			continue
		}
		err := m.reconcileTaskAgainstRead(ctx, p, node, read, t, now, exclusions)
		if err != nil && !errors.Is(err, errTaskDeleted) {
			m.log.Warn("mooncake task reconciliation failed", "node_uuid", node.UUID, "pool", p.name, "err", err)
		}
	}
	return nil
}

// syncDesiredLocked derives task creation and restore requests from the
// node's persisted scheduling state. This is why the scheduling hook no longer
// has to persist tasks or wait for the controller's master calls.
func (m *Module) syncDesiredLocked(node nodeInfo, tasks []task, reads []poolRead, now time.Time) ([]task, error) {
	actor := m.actorFor(node.UUID)
	if actor == "" {
		actor = "gpuworks"
	}
	switch node.Scheduling {
	case store.NodeDraining:
		for _, p := range m.cfg.pools {
			if p.protects(node) {
				continue
			}
			idx := -1
			for i := range tasks {
				if tasks[i].PoolName == p.name {
					idx = i
					break
				}
			}
			if idx < 0 {
				read := readForPool(reads, p.name)
				if read == nil || read.Err != nil || len(read.Ownership.ownedBy(node.UUID)) == 0 {
					continue
				}
				t, created, err := m.repo.ensureTask(node, p.name, actor, now)
				if err != nil {
					return tasks, err
				}
				if created {
					tasks = append(tasks, t)
					m.log.Info("mooncake maintenance requested", "node_uuid", node.UUID, "pool", p.name)
				}
				continue
			}
			t := &tasks[idx]
			if t.Phase != phaseRestoring && t.Phase != phaseAwaitingRemount {
				continue
			}
			// Returning to draining while restoration is still in progress.
			// A job that is still active is kept and resolved by the drain
			// state machine; it is never forgotten and recreated.
			t.Phase = phaseDraining
			t.LastError = ""
			t.Actor = actor
			if t.JobID == "" {
				t.JobStartedAt = nil
				resetJobProgress(t)
			} else {
				t.JobStartedAt = &now
			}
			if err := m.repo.saveTask(*t, "maintenance_resumed", "node drain requested again before restoration completed", now); err != nil {
				if errors.Is(err, errTaskDeleted) {
					return tasks, nil
				}
				return tasks, err
			}
			m.log.Info("mooncake maintenance resumed", "node_uuid", node.UUID, "pool", p.name)
		}
	case store.NodeSchedulable:
		for i := range tasks {
			t := &tasks[i]
			if t.Phase == phaseRestoring || t.Phase == phaseAwaitingRemount {
				continue
			}
			p := m.poolByName(t.PoolName)
			if p != nil && p.protects(node) {
				continue
			}
			t.Phase = phaseRestoring
			t.LastError = ""
			t.Actor = actor
			if err := m.repo.saveTask(*t, "restore_requested", "node scheduling restored", now); err != nil {
				if errors.Is(err, errTaskDeleted) {
					return tasks, nil
				}
				return tasks, err
			}
			m.log.Info("mooncake restore requested", "node_uuid", node.UUID, "pool", t.PoolName)
		}
	}
	return tasks, nil
}

func (m *Module) reconcileTaskAgainstRead(ctx context.Context, p *pool, node nodeInfo, read *poolRead, t *task, now time.Time, exclusions *drainTargetExclusions) error {
	if t.Phase == phaseFailed {
		// A failed task keeps its cause until the operator retries or changes
		// the scheduling intent. A later successful master read must not wipe
		// the reason shown in the console and the stop-gate refusal.
		return nil
	}
	if read.Err != nil {
		if transient(read.Err) {
			return m.recordError(t, read.Err, now)
		}
		if t.JobID != "" {
			return m.failTaskKeepingJob(t, read.Err.Error(), now)
		}
		return m.failTask(t, read.Err.Error(), now)
	}
	if err := m.clearTaskError(t, now); err != nil {
		return err
	}
	switch t.Phase {
	case phaseDraining:
		return m.reconcileDraining(ctx, p, node, read, t, now, exclusions)
	case phaseDrained:
		return m.reconcileDrained(node, read, t, now)
	case phaseRestoring, phaseAwaitingRemount:
		return m.reconcileRestoring(ctx, p, node, read, t, now)
	default:
		return m.failTask(t, "unknown maintenance phase "+string(t.Phase), now)
	}
}

func (m *Module) clearTaskError(t *task, now time.Time) error {
	if t.LastError == "" {
		return nil
	}
	t.LastError = ""
	return m.repo.saveTask(*t, "", "", now)
}

func (m *Module) recordError(t *task, err error, now time.Time) error {
	if err == nil {
		return nil
	}
	if t.LastError == err.Error() {
		return nil
	}
	t.LastError = err.Error()
	return m.repo.saveTask(*t, "", "", now)
}

func (m *Module) failTask(t *task, detail string, now time.Time) error {
	return m.failTaskWith(t, detail, now, false)
}

func (m *Module) failTaskKeepingJob(t *task, detail string, now time.Time) error {
	return m.failTaskWith(t, detail, now, true)
}

func (m *Module) failTaskWith(t *task, detail string, now time.Time, keepJob bool) error {
	if detail == "" {
		detail = "Mooncake drain failed"
	}
	if t.JobID != "" {
		t.LastJobID = t.JobID
	}
	t.Phase = phaseFailed
	t.LastError = detail
	if !keepJob {
		t.JobID = ""
		t.JobStartedAt = nil
	}
	m.log.Warn("mooncake drain failed", "node_uuid", t.NodeUUID, "pool", t.PoolName, "error", detail)
	return m.repo.saveTask(*t, "drain_failed", detail, now)
}

// reconcileDraining converges a task towards DRAINED using this tick's
// listing. It never sets a segment to DRAINING before creating a job: the
// real master only accepts OK sources and sets DRAINING itself. A DRAINING
// segment not owned by a tracked job is moved back to OK first; if another
// job owns it the master's 409 is waited out rather than losing its id.
func (m *Module) reconcileDraining(ctx context.Context, p *pool, node nodeInfo, read *poolRead, t *task, now time.Time, exclusions *drainTargetExclusions) error {
	ownership := read.Ownership
	changed := pruneUnownedSegments(t, node.UUID, ownership)
	merged, added := mergeSegments(t.Segments, ownedSegmentNames(ownership, node.UUID))
	t.Segments = merged
	changed = changed || added
	applyListingDetails(t, ownership)

	if len(t.Segments) == 0 {
		if t.JobID != "" {
			if err := m.advanceDrainJob(ctx, p, t, now); err != nil {
				return err
			}
			if t.JobID != "" || t.Phase == phaseFailed || t.Phase == phaseDrained {
				return nil
			}
		}
		t.Phase = phaseDrained
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		resetJobProgress(t)
		return m.repo.saveTask(*t, "drain_completed", "no Mooncake segments are mapped to this node", now)
	}

	waiting := false
	for i := range t.Segments {
		seg := &t.Segments[i]
		resolved, present := ownership.ByName[seg.Name]
		if !present {
			if seg.ObservedStatus != "ABSENT" {
				seg.ObservedStatus = "ABSENT"
				changed = true
			}
			if !seg.Drained {
				if t.JobID != "" {
					// A tracked job may already have succeeded before the
					// client vanished. Poll it before deciding that this
					// segment is an unrecoverable failure. A successful job
					// marks its covered segments drained in advanceDrainJob.
					continue
				}
				return m.failTask(t, "segment "+seg.Name+" is not mounted on the master", now)
			}
			continue
		}
		name := listingStatusName(resolved.Segment.Status)
		if seg.ObservedStatus != name {
			seg.ObservedStatus = name
			changed = true
		}
		switch name {
		case segmentOK:
			if seg.Drained {
				seg.Drained = false
				changed = true
			}
			if seg.JobID != "" && seg.JobID != t.JobID {
				seg.JobID = ""
				changed = true
			}
		case segmentDraining:
			if seg.Drained {
				seg.Drained = false
				changed = true
			}
			if seg.JobID != "" && seg.JobID != t.JobID {
				seg.JobID = ""
				changed = true
			}
			if t.JobID != "" && seg.JobID == t.JobID {
				continue // the tracked job owns this segment
			}
			// No tracked job owns it. Restore it to OK so CreateDrainJob can
			// accept it. A 409 means an untracked active job owns it: wait.
			if _, err := p.client.SetSegmentStatus(ctx, seg.Name, segmentOK); err != nil {
				if isMasterConflict(err) {
					waiting = true
					continue
				}
				if isMasterNotFound(err) {
					seg.ObservedStatus = "ABSENT"
					changed = true
					continue
				}
				if transient(err) {
					if changed {
						if saveErr := m.repo.saveTask(*t, "", "", now); saveErr != nil {
							return saveErr
						}
					}
					return m.recordError(t, err, now)
				}
				if t.JobID != "" {
					return m.failTaskKeepingJob(t, err.Error(), now)
				}
				return m.failTask(t, err.Error(), now)
			}
			seg.ObservedStatus = segmentOK
			seg.JobID = ""
			changed = true
		case segmentDrained:
			if !seg.Drained {
				seg.Drained = true
				changed = true
			}
		default:
			if t.JobID != "" {
				return m.failTaskKeepingJob(t, fmt.Sprintf("segment %s is in status %s", seg.Name, name), now)
			}
			return m.failTask(t, fmt.Sprintf("segment %s is in status %s", seg.Name, name), now)
		}
	}
	if changed {
		if err := m.repo.saveTask(*t, "", "", now); err != nil {
			return err
		}
	}

	if t.JobID != "" {
		if err := m.advanceDrainJob(ctx, p, t, now); err != nil {
			return err
		}
		if t.JobID != "" || t.Phase == phaseFailed || t.Phase == phaseDrained {
			return nil
		}
		// The job is resolved (success, terminal failure or gone). Continue
		// with the updated segment proofs: a successful job may have made
		// disappeared segments safe, and a lost job lets the pending check
		// report exactly which segments still cannot be proven drained.
	}
	if waiting {
		return nil
	}

	pending := make([]taskSegment, 0)
	for _, seg := range t.Segments {
		if seg.Drained {
			continue
		}
		if seg.ObservedStatus == segmentDraining {
			return nil // a segment is under an untracked active job
		}
		if seg.ObservedStatus != segmentOK {
			if seg.ObservedStatus == "ABSENT" {
				return m.failTask(t, "segment "+seg.Name+" is not mounted and no successful drain job covers it", now)
			}
			if t.JobID != "" {
				return m.failTaskKeepingJob(t, fmt.Sprintf("segment %s is in status %s", seg.Name, seg.ObservedStatus), now)
			}
			return m.failTask(t, fmt.Sprintf("segment %s is in status %s", seg.Name, seg.ObservedStatus), now)
		}
		pending = append(pending, seg)
	}
	if len(pending) == 0 {
		t.Phase = phaseDrained
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		return m.repo.saveTask(*t, "drain_completed", "all Mooncake segments are drained", now)
	}

	names := make([]string, 0, len(pending))
	for _, seg := range pending {
		names = append(names, seg.Name)
	}
	sort.Strings(names)
	targets, err := drainTargets(p, read, names, exclusions)
	if err != nil {
		return m.failTask(t, err.Error(), now)
	}
	created, err := p.client.CreateDrainJob(ctx, DrainJobRequest{
		Segments: names, TargetSegments: targets, MaxConcurrency: p.maxConcurrency,
	})
	if err != nil {
		if transient(err) || isMasterConflict(err) {
			// A 409 means a source or target changed between this tick's
			// listing and job creation (for example another drain started).
			// Read again next pass and retry; keep the task draining so the
			// operator does not have to retry a state race.
			return m.recordError(t, err, now)
		}
		if t.JobID != "" {
			return m.failTaskKeepingJob(t, err.Error(), now)
		}
		return m.failTask(t, err.Error(), now)
	}
	if created.JobID == "" {
		return m.failTask(t, "the master created a drain job without a job id", now)
	}
	t.JobID = created.JobID
	exclusions.markNodeDraining(node.UUID)
	t.LastJobID = created.JobID
	t.JobState = jobCreated
	t.JobSucceeded, t.JobFailed, t.JobBlocked, t.JobActive, t.MigratedBytes = 0, 0, 0, 0, 0
	t.JobMessage = ""
	t.LastError = ""
	started := now
	t.JobStartedAt = &started
	for i := range t.Segments {
		if t.Segments[i].Drained {
			continue
		}
		t.Segments[i].JobID = created.JobID
		t.Segments[i].Drained = false
		t.Segments[i].ObservedStatus = segmentDraining
	}
	m.log.Info("mooncake drain job created", "node_uuid", t.NodeUUID, "pool", t.PoolName, "job_id", created.JobID, "segments", strings.Join(names, ","))
	return m.repo.saveTask(*t, "drain_job_created", "drain job "+created.JobID+" created for segments: "+strings.Join(names, ", "), now)
}

// reconcileDrained verifies a completed drain from one fresh listing. A
// segment that is no longer DRAINED (or a newly owned segment) reopens the
// maintenance instead of trusting the old job success forever.
func (m *Module) reconcileDrained(node nodeInfo, read *poolRead, t *task, now time.Time) error {
	ownership := read.Ownership
	changed := pruneUnownedSegments(t, node.UUID, ownership)
	merged, added := mergeSegments(t.Segments, ownedSegmentNames(ownership, node.UUID))
	t.Segments = merged
	changed = changed || added
	applyListingDetails(t, ownership)
	if added {
		t.Phase = phaseDraining
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		resetJobProgress(t)
		return m.repo.saveTask(*t, "new_segments_detected", "segments newly mapped to the node; draining again", now)
	}
	for i := range t.Segments {
		seg := &t.Segments[i]
		resolved, present := ownership.ByName[seg.Name]
		if !present {
			if seg.ObservedStatus != "ABSENT" {
				seg.ObservedStatus = "ABSENT"
				changed = true
			}
			if !seg.Drained {
				t.Phase = phaseDraining
				t.JobID = ""
				t.JobStartedAt = nil
				resetJobProgress(t)
				return m.repo.saveTask(*t, "drain_reopened", "segment "+seg.Name+" is not mounted and not proven drained", now)
			}
			continue
		}
		name := listingStatusName(resolved.Segment.Status)
		if seg.ObservedStatus != name {
			seg.ObservedStatus = name
			changed = true
		}
		switch name {
		case segmentDrained:
			if !seg.Drained {
				seg.Drained = true
				changed = true
			}
		case segmentOK, segmentDraining:
			seg.Drained = false
			seg.JobID = ""
			t.Phase = phaseDraining
			t.JobID = ""
			t.JobStartedAt = nil
			t.LastError = ""
			resetJobProgress(t)
			action, detail := "draining_reapplied", "segment "+seg.Name+" is no longer drained; draining again"
			if seg.ObservedStatus == segmentDraining {
				action, detail = "drain_reopened", "segment "+seg.Name+" is draining but not proven complete; draining again"
			}
			return m.repo.saveTask(*t, action, detail, now)
		default:
			return m.failTask(t, fmt.Sprintf("segment %s is in status %s", seg.Name, name), now)
		}
	}
	if changed {
		return m.repo.saveTask(*t, "", "", now)
	}
	return nil
}
