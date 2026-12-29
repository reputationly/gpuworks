package mooncake

import (
	"context"
	"fmt"
	"time"
)

// reconcileRestoring cancels any drain still owning the segments, returns
// each segment to OK, and deletes the task once every tracked segment is OK
// or no longer mounted. Errors stay visible on the task and are retried; the
// stop gate stays closed throughout.
func (m *Module) reconcileRestoring(ctx context.Context, p *pool, t *task, now time.Time) error {
	info := infoFromTask(*t)
	details, err := m.segments(ctx, p)
	if err != nil {
		return m.recordError(t, err, now)
	}
	byName := segmentDetailsByName(details)
	names := m.discoverSegmentNames(p, info, details)
	merged, _ := mergeSegments(t.Segments, names)
	t.Segments = merged
	applyDetails(t.Segments, byName)
	changed := false

	if t.JobID != "" {
		jobID := t.JobID
		job, err := p.client.DrainJob(ctx, jobID)
		switch {
		case err == nil && !job.Terminal():
			_, cancelErr := p.client.CancelDrainJob(ctx, jobID)
			if cancelErr != nil && !isMasterNotFound(cancelErr) {
				return m.recordError(t, cancelErr, now)
			}
			t.LastJobID = jobID
			t.JobID = ""
			t.JobStartedAt = nil
			changed = true
		case err == nil:
			t.LastJobID = jobID
			t.JobID = ""
			t.JobStartedAt = nil
			changed = true
		case isMasterNotFound(err):
			t.LastJobID = jobID
			t.JobID = ""
			t.JobStartedAt = nil
			changed = true
		default:
			return m.recordError(t, err, now)
		}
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
				continue
			}
			return m.recordError(t, err, now)
		}
		name := segmentLifecycleName(status)
		if seg.ObservedStatus != name {
			seg.ObservedStatus = name
			changed = true
		}
		if name == segmentOK {
			continue
		}
		if _, err := p.client.SetSegmentStatus(ctx, seg.Name, segmentOK); err != nil {
			if isMasterNotFound(err) {
				seg.ObservedStatus = "ABSENT"
				changed = true
				continue
			}
			return m.recordError(t, err, now)
		}
		seg.ObservedStatus = segmentOK
		changed = true
	}
	allRestored := true
	for _, seg := range t.Segments {
		switch seg.ObservedStatus {
		case segmentOK, "ABSENT":
		default:
			allRestored = false
		}
	}
	if allRestored {
		clean := *t
		clean.LastError = ""
		return m.repo.deleteTask(clean, "restored", "Mooncake segments are back in OK", clean.Actor, now)
	}
	if changed {
		return m.repo.saveTask(*t, "", "", now)
	}
	return nil
}

// gateVerifyDrained is the synchronous stop-gate check for a task whose
// persisted phase is drained. It re-discovers segments and re-reads their
// lifecycle states: a segment back in OK closes the gate and reopens the
// maintenance task, and a newly mapped segment does the same.
func (m *Module) gateVerifyDrained(ctx context.Context, p *pool, info nodeInfo, t *task, actor string, now time.Time) error {
	details, err := m.segments(ctx, p)
	if err != nil {
		_ = m.recordError(t, err, now)
		return masterUnavailableRefusal(err)
	}
	byName := segmentDetailsByName(details)
	names := m.discoverSegmentNames(p, info, details)
	merged, added := mergeSegments(t.Segments, names)
	t.Segments = merged
	applyDetails(t.Segments, byName)
	if added {
		t.Phase = phaseDraining
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		resetJobProgress(t)
		if actor != "" {
			t.Actor = actor
		}
		if err := m.repo.saveTask(*t, "new_segments_detected", "a newly mapped segment needs draining before node removal", now); err != nil {
			return err
		}
		m.signal()
		return drainPendingRefusal()
	}
	changed := false
	for i := range t.Segments {
		seg := &t.Segments[i]
		status, err := p.client.SegmentStatus(ctx, seg.Name)
		if err != nil {
			if isMasterNotFound(err) {
				if seg.ObservedStatus != "ABSENT" {
					seg.ObservedStatus = "ABSENT"
					changed = true
				}
				if seg.Drained {
					continue
				}
				t.Phase = phaseDraining
				t.JobID = ""
				t.LastError = ""
				t.JobStartedAt = nil
				resetJobProgress(t)
				if actor != "" {
					t.Actor = actor
				}
				if saveErr := m.repo.saveTask(*t, "drain_reopened", "segment "+seg.Name+" is not mounted and not proven drained", now); saveErr != nil {
					return saveErr
				}
				m.signal()
				return drainPendingRefusal()
			}
			if transient(err) {
				_ = m.recordError(t, err, now)
				return masterUnavailableRefusal(err)
			}
			t.Phase = phaseFailed
			t.JobID = ""
			t.JobStartedAt = nil
			t.LastError = err.Error()
			if actor != "" {
				t.Actor = actor
			}
			if saveErr := m.repo.saveTask(*t, "drain_failed", t.LastError, now); saveErr != nil {
				return saveErr
			}
			m.signal()
			return drainFailedRefusal(t.LastError)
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
			t.LastError = ""
			t.JobStartedAt = nil
			resetJobProgress(t)
			if actor != "" {
				t.Actor = actor
			}
			if err := m.repo.saveTask(*t, "draining_reapplied", "segment "+seg.Name+" returned to OK before node removal; draining again", now); err != nil {
				return err
			}
			m.signal()
			return drainPendingRefusal()
		case segmentDraining:
			if !seg.Drained {
				t.Phase = phaseDraining
				t.JobID = ""
				t.JobStartedAt = nil
				t.LastError = ""
				resetJobProgress(t)
				if actor != "" {
					t.Actor = actor
				}
				if err := m.repo.saveTask(*t, "drain_reopened", "segment "+seg.Name+" is not proven drained", now); err != nil {
					return err
				}
				m.signal()
				return drainPendingRefusal()
			}
		case segmentDrained:
			if !seg.Drained {
				seg.Drained = true
				changed = true
			}
		default:
			t.Phase = phaseFailed
			t.JobID = ""
			t.JobStartedAt = nil
			t.LastError = fmt.Sprintf("segment %s is in status %s", seg.Name, name)
			if actor != "" {
				t.Actor = actor
			}
			if err := m.repo.saveTask(*t, "drain_failed", t.LastError, now); err != nil {
				return err
			}
			m.signal()
			return drainFailedRefusal(t.LastError)
		}
	}
	if changed {
		return m.repo.saveTask(*t, "", "", now)
	}
	return nil
}
