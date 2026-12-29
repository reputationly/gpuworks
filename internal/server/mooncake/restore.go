package mooncake

import (
	"context"
	"time"
)

// reconcileRestoring handles both restoring and awaiting_remount. It cancels
// any still-active drain job, returns DRAINING segments to OK, and never sends
// PUT OK for a DRAINED segment. A DRAINED segment needs the client to unmount
// and remount it; the task stays in awaiting_remount until Mooncake reports
// the node's segments as OK again.
func (m *Module) reconcileRestoring(ctx context.Context, p *pool, node nodeInfo, read *poolRead, t *task, now time.Time) error {
	ownership := read.Ownership
	changed := pruneUnownedSegments(t, node.UUID, ownership)
	merged, added := mergeSegments(t.Segments, ownedSegmentNames(ownership, node.UUID))
	t.Segments = merged
	changed = changed || added
	applyListingDetails(t, ownership)

	if t.JobID != "" {
		jobID := t.JobID
		job, err := p.client.DrainJob(ctx, jobID)
		switch {
		case err == nil && !job.Terminal():
			if _, cancelErr := p.client.CancelDrainJob(ctx, jobID); cancelErr != nil && !isMasterNotFound(cancelErr) {
				return m.recordError(t, cancelErr, now)
			}
			t.LastJobID = jobID
			clearJob(t, jobID)
			if saveErr := m.repo.saveTask(*t, "restore_canceled", "drain job "+jobID+" canceled for restoration", now); saveErr != nil {
				return saveErr
			}
			return nil // read the fresh post-cancel listing next tick
		case err == nil:
			t.LastJobID = jobID
			clearJob(t, jobID)
			if saveErr := m.repo.saveTask(*t, "restore_job_terminal", "drain job "+jobID+" is already terminal", now); saveErr != nil {
				return saveErr
			}
			return nil
		case isMasterNotFound(err):
			t.LastJobID = jobID
			clearJob(t, jobID)
			if saveErr := m.repo.saveTask(*t, "restore_job_lost", "drain job "+jobID+" was not found on the master", now); saveErr != nil {
				return saveErr
			}
			return nil
		default:
			return m.recordError(t, err, now)
		}
	}

	awaiting := false
	for i := range t.Segments {
		seg := &t.Segments[i]
		resolved, present := ownership.ByName[seg.Name]
		if !present {
			if seg.ObservedStatus != "ABSENT" {
				seg.ObservedStatus = "ABSENT"
				changed = true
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
			if seg.JobID != "" {
				seg.JobID = ""
				changed = true
			}
		case segmentDraining:
			// Normalized below, only after confirming no segment needs a
			// client remount first.
		default:
			// DRAINED is the important case: the status API cannot move it
			// to OK. UNMOUNTING family statuses are also client-owned.
			awaiting = true
		}
	}
	if awaiting {
		return m.enterAwaitingRemount(t, changed, now)
	}

	for i := range t.Segments {
		seg := &t.Segments[i]
		resolved, present := ownership.ByName[seg.Name]
		if !present || listingStatusName(resolved.Segment.Status) != segmentDraining {
			continue
		}
		if _, err := p.client.SetSegmentStatus(ctx, seg.Name, segmentOK); err != nil {
			if isMasterNotFound(err) {
				seg.ObservedStatus = "ABSENT"
				changed = true
				continue
			}
			if changed {
				if saveErr := m.repo.saveTask(*t, "", "", now); saveErr != nil {
					return saveErr
				}
			}
			return m.recordError(t, err, now)
		}
		seg.ObservedStatus = segmentOK
		seg.Drained = false
		seg.JobID = ""
		changed = true
	}

	presentOK := 0
	for _, seg := range t.Segments {
		if seg.ObservedStatus == segmentOK {
			presentOK++
		}
	}
	if presentOK == 0 {
		if len(t.Segments) == 0 {
			clean := *t
			clean.LastError = ""
			return m.repo.deleteTask(clean, "restored", "no Mooncake segments remain for this node", clean.Actor, now)
		}
		// The client may have unmounted the old segments and not mounted
		// its replacements yet. Do not report restoration until a segment
		// is actually back in OK.
		return m.enterAwaitingRemount(t, changed, now)
	}
	clean := *t
	clean.LastError = ""
	return m.repo.deleteTask(clean, "restored", "Mooncake segments are back in OK", clean.Actor, now)
}

func (m *Module) enterAwaitingRemount(t *task, changed bool, now time.Time) error {
	entered := t.Phase != phaseAwaitingRemount
	t.Phase = phaseAwaitingRemount
	if entered {
		changed = true
	}
	action, detail := "", ""
	if entered {
		action = "awaiting_remount"
		detail = "segment is DRAINED or unmounting; restart or remount the Mooncake client so the segment returns to OK"
	}
	if changed {
		return m.repo.saveTask(*t, action, detail, now)
	}
	return nil
}
