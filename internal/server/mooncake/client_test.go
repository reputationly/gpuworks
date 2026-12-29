package mooncake

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestMasterClientReadsAndWrites(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	base, err := url.Parse(f.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	c := newMasterClient(base, 2*time.Second)
	ctx := context.Background()

	segments, err := c.Segments(ctx)
	if err != nil || len(segments) != 1 || segments[0].Name != "seg-a" || segments[0].AllocatorCapacityBytes != 4<<30 {
		t.Fatalf("segments = %+v, %v", segments, err)
	}
	status, err := c.SegmentStatus(ctx, "seg-a")
	if err != nil || status.StatusName != segmentOK || status.Segment != "seg-a" {
		t.Fatalf("status = %+v, %v", status, err)
	}
	updated, err := c.SetSegmentStatus(ctx, "seg-a", segmentDraining)
	if err != nil || updated.StatusName != segmentDraining || updated.Segment != "seg-a" {
		t.Fatalf("set status = %+v, %v", updated, err)
	}
	if _, err := c.SetSegmentStatus(ctx, "seg-a", segmentOK); err != nil {
		t.Fatalf("restore segment to OK: %v", err)
	}
	created, err := c.CreateDrainJob(ctx, DrainJobRequest{Segments: []string{"seg-a"}, MaxConcurrency: 2})
	if err != nil || created.JobID == "" || created.Status != jobCreated {
		t.Fatalf("create job = %+v, %v", created, err)
	}
	job, err := c.DrainJob(ctx, created.JobID)
	if err != nil || job.JobID != created.JobID || job.State() != jobCreated || len(job.Segments) != 1 {
		t.Fatalf("query job = %+v, %v", job, err)
	}
	if got := f.segmentStatus("seg-a"); got != segmentDraining {
		t.Fatalf("source segment after create = %q, want DRAINING", got)
	}
	canceled, err := c.CancelDrainJob(ctx, created.JobID)
	if err != nil || canceled.Status != jobCanceled {
		t.Fatalf("cancel job = %+v, %v", canceled, err)
	}
	if got := f.segmentStatus("seg-a"); got != segmentOK {
		t.Fatalf("source segment after cancel = %q, want OK", got)
	}
}

func TestMasterClientErrorsStayTypedAndSafe(t *testing.T) {
	f := newFakeMaster(t)
	f.addSegment("seg-a", "192.0.2.10:50052", 4<<30, 1<<30)
	base, err := url.Parse(f.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	c := newMasterClient(base, 2*time.Second)
	ctx := context.Background()

	if _, err := c.SetSegmentStatus(ctx, "missing", segmentDraining); err == nil || !isMasterNotFound(err) {
		t.Fatalf("missing segment error = %v, want a 404", err)
	}
	if _, err := c.SetSegmentStatus(ctx, "seg-a", "BAD"); err == nil {
		t.Fatal("an invalid lifecycle status was accepted locally")
	}
	if _, err := c.CreateDrainJob(ctx, DrainJobRequest{Segments: []string{"unknown"}, MaxConcurrency: 1}); err == nil || transient(err) {
		t.Fatalf("unknown segment create error = %v, want a non-transient refusal", err)
	}
	if _, err := c.DrainJob(ctx, "missing"); err == nil || !isMasterNotFound(err) {
		t.Fatalf("missing job error = %v, want a 404", err)
	}
	created, err := c.CreateDrainJob(ctx, DrainJobRequest{Segments: []string{"seg-a"}, MaxConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	// The real master owns the DRAINING transition and rejects status or
	// cancel changes while a job is active.
	_, err = c.SetSegmentStatus(ctx, "seg-a", segmentOK)
	if err == nil || !strings.Contains(err.Error(), "409") || !strings.Contains(err.Error(), "unfinished drain job") {
		t.Fatalf("409 error = %v", err)
	}
	f.setJobActive(created.JobID, 1)
	_, err = c.CancelDrainJob(ctx, created.JobID)
	if err == nil || !strings.Contains(err.Error(), "409") || !strings.Contains(err.Error(), "active migration tasks") {
		t.Fatalf("cancel with active tasks = %v", err)
	}
	f.setJobState(created.JobID, jobSuccess, "")
	_, err = c.SetSegmentStatus(ctx, "seg-a", segmentOK)
	if err == nil || !strings.Contains(err.Error(), "409") || !strings.Contains(err.Error(), "cannot be changed") {
		t.Fatalf("DRAINED -> OK error = %v, want a 409", err)
	}

	f.setDown(true)
	if _, err := c.Segments(ctx); err == nil || !transient(err) {
		t.Fatalf("unavailable master error = %v, want transient", err)
	}
}
