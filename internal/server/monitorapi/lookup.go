package monitorapi

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"gpuworks.ai/gpuworks/internal/server/api/dto"
	"gpuworks.ai/gpuworks/internal/server/tracecontext"
	"gpuworks.ai/gpuworks/internal/server/uxrecord"
)

// LookupQuery is RequestSource.Lookup's query: one id, a window within
// uxrecord.MaxLookupWindow, and the tenant whose requests are searched (ADR
// 0099 decision 5): the source reads that tenant's deployments and keys
// through the store's tenant handle.
type LookupQuery struct {
	Tenant       uint
	TraceID      tracecontext.TraceID
	RequestID    string
	FromMS, ToMS int64
	Limit        int
}

// Lookup windows. Neither id is indexed, so the window is what the lookup
// costs (ADR 0046).
const (
	// lookupDefaultWindow is searched, ending now, when the query names no
	// window and neither id carries a plausible time.
	lookupDefaultWindow = time.Hour
	// A trace id the gateway started carries the millisecond it was minted,
	// a little after the request arrived (the gateway reads the body to
	// find the model first): search from a while before to a little after.
	lookupBeforeTraceTime = 10 * time.Minute
	lookupAfterTraceTime  = time.Minute
	// A New API request id starts with the UTC time it was minted
	// (YYYYMMDDHHMMSS). The gateway receives the request a little after
	// that second, and retries may delay it further: search both sides.
	lookupBeforeRequestTime = 10 * time.Minute
	lookupAfterRequestTime  = 10 * time.Minute
	// traceTimeHorizon is how far back a timestamp carried by a trace or
	// request id is believed: past the request store's retention (7 days)
	// nothing is found anyway, and an upstream's random id rarely decodes
	// inside it.
	traceTimeHorizon = 8 * 24 * time.Hour
)

// Window sources (dto.MonitorRequestLookup.Window).
const (
	lookupWindowRequested   = "requested"
	lookupWindowTraceTime   = "trace_time"
	lookupWindowRequestTime = "request_time"
	lookupWindowDefault     = "default"
)

// LookupRequests serves GET /monitor/requests/lookup. A query it refuses (no
// id or both, a malformed trace id, a window too long) comes back as
// Deps.BadQuery wrapped with the reason.
func (s *Service) LookupRequests(ctx context.Context, tenant uint, q dto.MonitorRequestLookupQuery) (dto.MonitorRequestLookup, error) {
	src := s.deps.Requests
	now := s.deps.now()
	traceText, requestID := strings.TrimSpace(q.TraceID), strings.TrimSpace(q.RequestID)
	if (traceText == "") == (requestID == "") {
		return dto.MonitorRequestLookup{}, fmt.Errorf("%w: give one of trace_id and request_id", s.badQuery())
	}
	var trace tracecontext.TraceID
	if traceText != "" {
		var ok bool
		if trace, ok = tracecontext.ParseTraceID(traceText); !ok {
			return dto.MonitorRequestLookup{}, fmt.Errorf("%w: trace_id must be 32 hex digits, not all zero", s.badQuery())
		}
	}
	requestAt, hasRequestTime := requestIDTime(requestID)
	if q.ToMS-q.FromMS > uxrecord.MaxLookupWindow.Milliseconds() {
		return dto.MonitorRequestLookup{}, fmt.Errorf("%w: the window is longer than %s", s.badQuery(), uxrecord.MaxLookupWindow)
	}
	out := dto.MonitorRequestLookup{AsOf: now.UnixMilli(), Requests: []dto.MonitorRequest{}, Deployments: []dto.MonitorLookupDeployment{}}
	if src == nil {
		return out, nil
	}

	type window struct {
		from, to int64
		source   string
	}
	var windows []window
	defaultWindow := window{now.Add(-lookupDefaultWindow).UnixMilli(), now.UnixMilli(), lookupWindowDefault}
	switch {
	case q.FromMS > 0:
		windows = []window{{q.FromMS, q.ToMS, lookupWindowRequested}}
	case !trace.IsZero() && plausibleTraceTime(trace.Time(), now):
		at := trace.Time()
		// An upstream's random id that happens to decode to a recent time
		// is not found there; the default window is searched next.
		windows = []window{{at.Add(-lookupBeforeTraceTime).UnixMilli(), at.Add(lookupAfterTraceTime).UnixMilli(), lookupWindowTraceTime}, defaultWindow}
	case hasRequestTime && plausibleRequestTime(requestAt, now):
		// A request id carrying a New API UTC timestamp can locate a request
		// older than the default hour; the default hour is still searched
		// next in case the prefix belongs to some other numbering scheme.
		windows = []window{{requestAt.Add(-lookupBeforeRequestTime).UnixMilli(), requestAt.Add(lookupAfterRequestTime).UnixMilli(), lookupWindowRequestTime}, defaultWindow}
	default:
		windows = []window{defaultWindow}
	}

	var records []uxrecord.Request
	used := windows[0]
	for _, w := range windows {
		found, cover, err := src.Lookup(ctx, LookupQuery{Tenant: tenant, TraceID: trace, RequestID: requestID, FromMS: w.from, ToMS: w.to, Limit: q.Limit})
		if errors.Is(err, ErrBadHistoryQuery) {
			return dto.MonitorRequestLookup{}, fmt.Errorf("%w: %w", s.badQuery(), err)
		}
		if err != nil {
			return dto.MonitorRequestLookup{}, err
		}
		used, records = w, found
		out.Coverage = cover
		if len(found) > 0 {
			break
		}
	}
	out.FromMS, out.ToMS, out.Window = used.from, used.to, used.source

	names := src.KeyNames()
	var ids []uint
	for _, r := range records {
		rec := recordDTO(r, names)
		if requestID != "" {
			rec.MatchedBy = matchedByID(r, requestID)
		}
		out.Requests = append(out.Requests, rec)
		if !slices.Contains(ids, r.DeploymentID) {
			ids = append(ids, r.DeploymentID)
		}
	}
	deployments := src.DeploymentNames(ids)
	for _, id := range ids {
		d := deployments[id]
		out.Deployments = append(out.Deployments, dto.MonitorLookupDeployment{ID: id, Name: d.Name, Deleted: d.Deleted})
	}
	return out, nil
}

// plausibleTraceTime reports whether a trace id's decoded time could be the
// gateway's: within the horizon and not in the future (beyond clock skew).
func plausibleTraceTime(at, now time.Time) bool {
	return !at.Before(now.Add(-traceTimeHorizon)) && !at.After(now.Add(lookupAfterTraceTime))
}

// requestIDTime extracts the UTC timestamp New API places at the start of
// its request ids (YYYYMMDDHHMMSS). An id without that prefix, or whose
// prefix is not a valid time, carries no usable timestamp.
func requestIDTime(id string) (time.Time, bool) {
	if len(id) < 14 {
		return time.Time{}, false
	}
	for i := 0; i < 14; i++ {
		if id[i] < '0' || id[i] > '9' {
			return time.Time{}, false
		}
	}
	at, err := time.ParseInLocation("20060102150405", id[:14], time.UTC)
	if err != nil {
		return time.Time{}, false
	}
	return at, true
}

// plausibleRequestTime reports whether a timestamp carried by a New API
// request id could name a request the gateway retained and received recently.
func plausibleRequestTime(at, now time.Time) bool {
	return !at.Before(now.Add(-traceTimeHorizon)) && !at.After(now.Add(lookupAfterRequestTime))
}

// matchedByID says which request id field(s) matched a request-id lookup:
// the gateway's own id, the upstream gateway's external id, or both when the
// caller sent the same value that the gateway minted.
func matchedByID(r uxrecord.Request, id string) string {
	native := r.ID == id
	external := r.ExternalRequestID != "" && r.ExternalRequestID == id
	switch {
	case native && external:
		return "both"
	case native:
		return "request_id"
	case external:
		return "external_request_id"
	default:
		return ""
	}
}
