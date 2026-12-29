package mooncake

import (
	"context"
	"strings"
	"time"
)

func readForPool(reads []poolRead, name string) *poolRead {
	for i := range reads {
		if reads[i].Pool.name == name {
			return &reads[i]
		}
	}
	return nil
}

func hasOwnedSegments(reads []poolRead, nodeUUID string) bool {
	for i := range reads {
		if len(reads[i].Ownership.ownedBy(nodeUUID)) > 0 {
			return true
		}
	}
	return false
}

// advanceDrainJob polls an active job. A job id is never dropped while the
// job may still be active: if cancellation fails, the task fails but keeps the
// id and start time for the next retry or restore attempt.
func (m *Module) advanceDrainJob(ctx context.Context, p *pool, t *task, now time.Time) error {
	jobID := t.JobID
	job, err := p.client.DrainJob(ctx, jobID)
	if err != nil {
		if isMasterNotFound(err) {
			t.LastJobID = jobID
			clearJob(t, jobID)
			return m.repo.saveTask(*t, "drain_job_lost", "drain job "+jobID+" was not found on the master; reconciling segment state", now)
		}
		if transient(err) {
			return m.recordError(t, err, now)
		}
		return m.failTaskKeepingJob(t, err.Error(), now)
	}
	switch job.State() {
	case jobSuccess:
		setJobProgress(t, job)
		for i := range t.Segments {
			if t.Segments[i].JobID == jobID {
				t.Segments[i].Drained = true
				t.Segments[i].JobID = ""
			}
		}
		t.LastJobID = jobID
		t.JobID = ""
		t.JobStartedAt = nil
		t.LastError = ""
		for _, seg := range t.Segments {
			if !seg.Drained {
				if err := m.repo.saveTask(*t, "drain_job_succeeded", "drain job "+jobID+" succeeded; more segments still need draining", now); err != nil {
					return err
				}
				return nil
			}
		}
		t.Phase = phaseDrained
		return m.repo.saveTask(*t, "drain_job_succeeded", "drain job "+jobID+" succeeded; all segments are drained", now)
	case jobFailed, jobCanceled:
		setJobProgress(t, job)
		for i := range t.Segments {
			if t.Segments[i].JobID == jobID {
				t.Segments[i].Drained = false
				t.Segments[i].JobID = ""
			}
		}
		detail := "drain job " + jobID + " " + strings.ToLower(job.State())
		if job.Message != "" {
			detail += ": " + job.Message
		}
		t.LastJobID = jobID
		t.JobID = ""
		t.JobStartedAt = nil
		return m.failTask(t, detail, now)
	}
	if setJobProgress(t, job) {
		if err := m.repo.saveTask(*t, "", "", now); err != nil {
			return err
		}
	}
	if t.JobStartedAt != nil && now.Sub(*t.JobStartedAt) > p.drainTimeout {
		detail := "drain job " + jobID + " timed out after " + p.drainTimeout.String()
		if _, cancelErr := p.client.CancelDrainJob(ctx, jobID); cancelErr != nil {
			if isMasterNotFound(cancelErr) {
				t.LastJobID = jobID
				clearJob(t, jobID)
				return m.failTask(t, detail+"; the job was no longer present", now)
			}
			// The job is still active (for example it has in-flight moves).
			return m.failTaskKeepingJob(t, detail+"; cancel failed: "+cancelErr.Error(), now)
		}
		t.LastJobID = jobID
		clearJob(t, jobID)
		return m.failTask(t, detail+"; the job was canceled", now)
	}
	return nil
}

func clearJob(t *task, jobID string) {
	t.JobID = ""
	t.JobStartedAt = nil
	for i := range t.Segments {
		if t.Segments[i].JobID == jobID {
			t.Segments[i].JobID = ""
		}
	}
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
