package api

import (
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"gpuworks.ai/gpuworks/internal/server/deployment"
	"gpuworks.ai/gpuworks/internal/server/provider"
)

func (a *apiHandlers) createProviderInstance(w http.ResponseWriter, r *http.Request) {
	if a.d.Providers == nil {
		writeErr(w, http.StatusServiceUnavailable, unavailable(errNoProviders))
		return
	}
	var req provider.CreateInstanceRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if !validateName(w, req.Name) || !a.nodeEnrollmentOpen(w) {
		return
	}
	id := parseUint(chi.URLParam(r, "id"))
	inst, err := a.d.Providers.CreateInstance(r.Context(), id, req)
	if err != nil {
		writeProviderOpErr(w, err)
		return
	}
	a.appendProviderAudit(r, id)
	writeJSON(w, http.StatusCreated, inst)
}

func (a *apiHandlers) deleteProviderInstance(w http.ResponseWriter, r *http.Request) {
	if a.d.Providers == nil {
		writeErr(w, http.StatusServiceUnavailable, unavailable(errNoProviders))
		return
	}
	providerID := parseUint(chi.URLParam(r, "id"))
	externalID := chi.URLParam(r, "externalID")
	force, ok := singleBoolQuery(w, r, "force")
	if !ok {
		return
	}
	if err := a.allowProviderNodeStop(
		r.Context(), providerID, externalID, a.operatorName(r), force,
		requestDeleter(r).PlatformAdministrator, deployment.NodeStopProviderRelease,
	); err != nil {
		writeProviderStopErr(w, err)
		return
	}
	err := a.d.Providers.DeleteInstanceAudited(r.Context(), a.audit(r), providerID, externalID)
	if err != nil {
		writeProviderOpErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
}

func (a *apiHandlers) powerProviderInstance(w http.ResponseWriter, r *http.Request) {
	if a.d.Providers == nil {
		writeErr(w, http.StatusServiceUnavailable, unavailable(errNoProviders))
		return
	}
	var req struct {
		Action string `json:"action"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	var on bool
	switch strings.ToLower(strings.TrimSpace(req.Action)) {
	case "on", "power_on", "start", "running":
		on = true
	case "off", "power_off", "stop", "stopped":
		on = false
	default:
		writeProductError(w, http.StatusBadRequest, ErrorProviderActionInvalid, "action must be on or off", nil)
		return
	}
	id := parseUint(chi.URLParam(r, "id"))
	externalID := chi.URLParam(r, "externalID")
	if !on {
		force, ok := singleBoolQuery(w, r, "force")
		if !ok {
			return
		}
		if err := a.allowProviderNodeStop(
			r.Context(), id, externalID, a.operatorName(r), force,
			requestDeleter(r).PlatformAdministrator, deployment.NodeStopProviderPowerOff,
		); err != nil {
			writeProviderStopErr(w, err)
			return
		}
	}
	err := a.d.Providers.Power(r.Context(), id, externalID, on)
	if err != nil {
		writeProviderOpErr(w, err)
		return
	}
	a.appendProviderAudit(r, id)
	writeJSON(w, http.StatusOK, map[string]string{"status": "accepted"})
}

func (a *apiHandlers) resizeProviderInstance(w http.ResponseWriter, r *http.Request) {
	if a.d.Providers == nil {
		writeErr(w, http.StatusServiceUnavailable, unavailable(errNoProviders))
		return
	}
	var req provider.ResizeInstanceRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	id := parseUint(chi.URLParam(r, "id"))
	err := a.d.Providers.ResizeInstance(r.Context(), id, chi.URLParam(r, "externalID"), req)
	if err != nil {
		writeProviderOpErr(w, err)
		return
	}
	a.appendProviderAudit(r, id)
	writeJSON(w, http.StatusOK, map[string]string{"status": "accepted"})
}
