package mooncake

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// reconcileTask reloads one (node, pool) task under the node lock and
// advances its desired state. It is safe for the service loop and a
// lifecycle hook to request the same task: the lock serializes them and each
// pass reads the persisted state first.
func (m *Module) reconcileTask(ctx context.Context, nodeUUID, poolName string) error {
	if !m.enabled() {
		return nil
	}
	unlock := m.locks.lock(nodeUUID)
	defer unlock()
	return m.reconcileTaskLocked(ctx, nodeUUID, poolName)
}

func (m *Module) reconcileTaskLocked(ctx context.Context, nodeUUID, poolName string) error {
	tasks, err := m.repo.tasksForNode(nodeUUID)
	if err != nil {
		return err
	}
	var t *task
	for i := range tasks {
		if tasks[i].PoolName == poolName {
			copy := tasks[i]
			t = &copy
			break
		}
	}
	if t == nil {
		return nil
	}
	p := m.poolByName(poolName)
	if p == nil {
		return nil // the pool was removed from configuration; keep the row for diagnosis
	}
	if p.protects(infoFromTask(*t)) {
		return nil // protected nodes are never modified
	}
	now := m.now().UTC()
	switch t.Phase {
	case phaseDraining:
		return m.reconcileDraining(ctx, p, t, now)
	case phaseDrained:
		return m.reconcileDrained(ctx, p, t, now)
	case phaseRestoring:
		return m.reconcileRestoring(ctx, p, t, now)
	case phaseFailed:
		return nil // an operator retry is required
	default:
		return m.failTask(t, "unknown maintenance phase "+string(t.Phase), now)
	}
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
	if detail == "" {
		detail = "Mooncake drain failed"
	}
	if t.JobID != "" {
		t.LastJobID = t.JobID
	}
	t.Phase = phaseFailed
	t.JobID = ""
	t.JobStartedAt = nil
	t.LastError = detail
	m.log.Warn("mooncake drain failed", "node_uuid", t.NodeUUID, "pool", t.PoolName, "error", detail)
	return m.repo.saveTask(*t, "drain_failed", detail, now)
}

func resetJobProgress(t *task) {
	t.JobState = ""
	t.JobSucceeded, t.JobFailed, t.JobBlocked, t.JobActive, t.MigratedBytes = 0, 0, 0, 0, 0
	t.JobMessage = ""
}

// reconcileDraining drives one maintenance task to phaseDrained. It keeps
// its segments DRAINING, covers every segment that is not already proven
// drained with a drain job, and only marks the task drained after the master
// reports that job SUCCEEDED (or a segment is explicitly DRAINED). Any newly
// discovered segment resets that proof requirement for itself.
func (m *Module) reconcileDraining(ctx context.Context, p *pool, t *task, now time.Time) error {
	info := infoFromTask(*t)
	details, err := m.segments(ctx, p)
	if err != nil {
		if transient(err) {
			return m.recordError(t, err, now)
		}
		return m.failTask(t, err.Error(), now)
	}
	byName := segmentDetailsByName(details)
	names := m.discoverSegmentNames(p, info, details)
	merged, added := mergeSegments(t.Segments, names)
	t.Segments = merged
	applyDetails(t.Segments, byName)
	changed := added
	if len(t.Segments) == 0 {
		t.Phase = phaseDrained
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		return m.repo.saveTask(*t, "drain_completed", "no Mooncake segments are mapped to this node", now)
	}
	for i := range t.Segments {
		seg := &t.Segments[i]
		status, err := p.client.SegmentStatus(ctx, seg.Name)
		if err != nil {
			if isMasterNotFound(err) {
				if seg.Drained {
					if seg.ObservedStatus != "ABSENT" {
						seg.ObservedStatus = "ABSENT"
						changed = true
					}
					continue
				}
				return m.failTask(t, "segment "+seg.Name+" is not mounted on the master", now)
			}
			if transient(err) {
				if changed {
					if saveErr := m.repo.saveTask(*t, "", "", now); saveErr != nil {
						return saveErr
					}
				}
				return m.recordError(t, err, now)
			}
			return m.failTask(t, err.Error(), now)
		}
		name := segmentLifecycleName(status)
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
			if _, err := p.client.SetSegmentStatus(ctx, seg.Name, segmentDraining); err != nil {
				if transient(err) {
					if changed {
						if saveErr := m.repo.saveTask(*t, "", "", now); saveErr != nil {
							return saveErr
						}
					}
					return m.recordError(t, err, now)
				}
				return m.failTask(t, err.Error(), now)
			}
			seg.ObservedStatus = segmentDraining
			changed = true
		case segmentDraining:
			// already skipping new allocations; it still needs a succeeded
			// job unless it was already covered by one.
		case segmentDrained:
			if !seg.Drained {
				seg.Drained = true
				changed = true
			}
		default:
			return m.failTask(t, fmt.Sprintf("segment %s is in status %s", seg.Name, name), now)
		}
	}

	if t.JobID != "" {
		done, err := m.advanceDrainJob(ctx, p, t, now)
		if err != nil {
			if changed {
				if saveErr := m.repo.saveTask(*t, "", "", now); saveErr != nil {
					return saveErr
				}
			}
			return err
		}
		if done {
			if changed {
				if err := m.repo.saveTask(*t, "", "", now); err != nil {
					return err
				}
			}
			return nil
		}
	} else if changed {
		if err := m.repo.saveTask(*t, "", "", now); err != nil {
			return err
		}
	}

	pending := make([]taskSegment, 0)
	for i := range t.Segments {
		if t.Segments[i].Drained {
			continue
		}
		switch t.Segments[i].ObservedStatus {
		case segmentDraining, segmentDrained:
		default:
			// The status loop normally sets DRAINING before this point. If
			// another writer changed it meanwhile, do not start a job for it.
			return nil
		}
		pending = append(pending, t.Segments[i])
	}
	if len(pending) == 0 {
		t.Phase = phaseDrained
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		return m.repo.saveTask(*t, "drain_completed", "all segments are drained", now)
	}
	if t.JobID != "" {
		return nil // a job is already running; its next poll may finish it
	}
	segmentNames := make([]string, 0, len(pending))
	for _, seg := range pending {
		segmentNames = append(segmentNames, seg.Name)
	}
	sort.Strings(segmentNames)
	created, err := p.client.CreateDrainJob(ctx, DrainJobRequest{
		Segments: segmentNames, TargetSegments: p.targetSegments, MaxConcurrency: p.maxConcurrency,
	})
	if err != nil {
		if transient(err) {
			return m.recordError(t, err, now)
		}
		return m.failTask(t, err.Error(), now)
	}
	if created.JobID == "" {
		return m.failTask(t, "the master created a drain job without a job id", now)
	}
	t.JobID = created.JobID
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
	}
	m.log.Info("mooncake drain job created", "node_uuid", t.NodeUUID, "pool", t.PoolName, "job_id", created.JobID, "segments", strings.Join(segmentNames, ","))
	return m.repo.saveTask(*t, "drain_job_created", "drain job "+created.JobID+" created for segments: "+strings.Join(segmentNames, ", "), now)
}

// advanceDrainJob polls an active job. done reports whether the caller should
// return immediately because the job is still running (or was just resolved);
// a failure is returned as an error from a persisted failed task.
func (m *Module) advanceDrainJob(ctx context.Context, p *pool, t *task, now time.Time) (bool, error) {
	jobID := t.JobID
	job, err := p.client.DrainJob(ctx, jobID)
	if err != nil {
		if isMasterNotFound(err) {
			t.LastJobID = jobID
			t.JobID = ""
			t.JobStartedAt = nil
			return true, m.failTask(t, "drain job "+jobID+" was not found on the master (it may have restarted); retry the maintenance", now)
		}
		if transient(err) {
			return true, m.recordError(t, err, now)
		}
		t.LastJobID = jobID
		t.JobID = ""
		t.JobStartedAt = nil
		return true, m.failTask(t, err.Error(), now)
	}
	switch job.State() {
	case jobSuccess:
		setJobProgress(t, job)
		for i := range t.Segments {
			if t.Segments[i].JobID == jobID && !t.Segments[i].Drained {
				t.Segments[i].Drained = true
			}
		}
		t.LastJobID = jobID
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		remaining := false
		for _, seg := range t.Segments {
			if !seg.Drained {
				remaining = true
				break
			}
		}
		if remaining {
			if err := m.repo.saveTask(*t, "drain_job_succeeded", "drain job "+jobID+" succeeded; more segments still need draining", now); err != nil {
				return true, err
			}
			return true, nil
		}
		t.Phase = phaseDrained
		if err := m.repo.saveTask(*t, "drain_job_succeeded", "drain job "+jobID+" succeeded; all segments are drained", now); err != nil {
			return true, err
		}
		return true, nil
	case jobFailed, jobCanceled:
		setJobProgress(t, job)
		detail := "drain job " + jobID + " " + strings.ToLower(job.State())
		if job.Message != "" {
			detail += ": " + job.Message
		}
		t.LastJobID = jobID
		t.JobID = ""
		t.JobStartedAt = nil
		return true, m.failTask(t, detail, now)
	}
	if setJobProgress(t, job) {
		if err := m.repo.saveTask(*t, "", "", now); err != nil {
			return true, err
		}
	}
	if t.JobStartedAt != nil && now.Sub(*t.JobStartedAt) > p.drainTimeout {
		detail := "drain job " + jobID + " timed out after " + p.drainTimeout.String()
		if _, cancelErr := p.client.CancelDrainJob(ctx, jobID); cancelErr != nil && !isMasterNotFound(cancelErr) {
			detail += "; cancel failed: " + cancelErr.Error()
		}
		t.LastJobID = jobID
		t.JobID = ""
		t.JobStartedAt = nil
		return true, m.failTask(t, detail, now)
	}
	return true, nil
}

// setJobProgress copies the master's counters into the task, returning
// whether anything the UI shows changed.
func setJobProgress(t *task, job DrainJob) bool {
	state := job.State()
	if t.JobState == state && t.JobSucceeded == job.Succeeded && t.JobFailed == job.Failed &&
		t.JobBlocked == job.Blocked && t.JobActive == job.Active && t.MigratedBytes == job.MigratedBytes &&
		t.JobMessage == job.Message {
		return false
	}
	t.JobState = state
	t.JobSucceeded, t.JobFailed, t.JobBlocked, t.JobActive, t.MigratedBytes = job.Succeeded, job.Failed, job.Blocked, job.Active, job.MigratedBytes
	t.JobMessage = job.Message
	return true
}

// reconcileDrained keeps a completed drain from silently decaying: a master
// restart can lose DRAINING (the API is not HA-logged), a segment can be
// remounted, and a new segment can appear. In each case the task re-enters
// draining and the gate closes again.
func (m *Module) reconcileDrained(ctx context.Context, p *pool, t *task, now time.Time) error {
	info := infoFromTask(*t)
	details, err := m.segments(ctx, p)
	if err != nil {
		if transient(err) {
			return m.recordError(t, err, now)
		}
		return m.failTask(t, err.Error(), now)
	}
	byName := segmentDetailsByName(details)
	names := m.discoverSegmentNames(p, info, details)
	merged, added := mergeSegments(t.Segments, names)
	t.Segments = merged
	applyDetails(t.Segments, byName)
	changed := added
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
		status, err := p.client.SegmentStatus(ctx, seg.Name)
		if err != nil {
			if isMasterNotFound(err) {
				if seg.ObservedStatus != "ABSENT" {
					seg.ObservedStatus = "ABSENT"
					changed = true
				}
				if !seg.Drained {
					t.Phase = phaseDraining
					t.LastError = ""
					resetJobProgress(t)
					changed = false
					return m.repo.saveTask(*t, "drain_reopened", "segment "+seg.Name+" is not mounted and not proven drained", now)
				}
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
			return m.failTask(t, err.Error(), now)
		}
		name := segmentLifecycleName(status)
		if seg.ObservedStatus != name {
			seg.ObservedStatus = name
			changed = true
		}
		switch name {
		case segmentOK:
			seg.Drained = false
			seg.JobID = ""
			t.Phase = phaseDraining
			t.JobID = ""
			t.JobStartedAt = nil
			t.LastError = ""
			resetJobProgress(t)
			return m.repo.saveTask(*t, "draining_reapplied", "segment "+seg.Name+" returned to OK; draining again", now)
		case segmentDraining:
			if !seg.Drained {
				t.Phase = phaseDraining
				t.JobID = ""
				t.LastError = ""
				resetJobProgress(t)
				return m.repo.saveTask(*t, "drain_reopened", "segment "+seg.Name+" is not proven drained", now)
			}
		case segmentDrained:
			if !seg.Drained {
				seg.Drained = true
				changed = true
			}
		default:
			return m.failTask(t, fmt.Sprintf("segment %s is in status %s", seg.Name, name), now)
		}
	}
	if changed {
		return m.repo.saveTask(*t, "", "", now)
	}
	return nil
}
