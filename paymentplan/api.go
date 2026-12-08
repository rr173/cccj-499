package paymentplan

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"
)

// API exposes the payment-plan service over HTTP.
type API struct {
	svc *Service
	cfg *ConfigManager
	mux *http.ServeMux
}

// NewAPI builds the HTTP handler tree.
func NewAPI(svc *Service, cfg *ConfigManager) *API {
	a := &API{svc: svc, cfg: cfg, mux: http.NewServeMux()}
	a.mux.HandleFunc("POST /v1/plans", a.handleSchedule)
	a.mux.HandleFunc("POST /v1/plans/reschedule", a.handleReschedule)
	a.mux.HandleFunc("POST /v1/plans/cancel", a.handleCancel)
	a.mux.HandleFunc("GET /v1/plans", a.handleGet)
	a.mux.HandleFunc("GET /v1/ledger", a.handleLedger)
	a.mux.HandleFunc("GET /admin/config", a.handleGetConfig)
	a.mux.HandleFunc("POST /admin/config/reload", a.handleReloadConfig)
	a.mux.HandleFunc("POST /admin/migration/phase", a.handleSetPhase)
	a.mux.HandleFunc("GET /healthz", a.handleHealth)
	return a
}

// Handler returns the root http.Handler.
func (a *API) Handler() http.Handler { return a.mux }

// ---- request/response shapes ----

type scheduleRequest struct {
	MerchantID  string    `json:"merchant_id"`
	BizNo       string    `json:"biz_no"`
	AmountCents int64     `json:"amount_cents"`
	ExecuteAt   time.Time `json:"execute_at"`
}

type rescheduleRequest struct {
	MerchantID  string    `json:"merchant_id"`
	BizNo       string    `json:"biz_no"`
	AmountCents *int64    `json:"amount_cents,omitempty"`
	ExecuteAt   time.Time `json:"execute_at"`
}

type cancelRequest struct {
	MerchantID string `json:"merchant_id"`
	BizNo      string `json:"biz_no"`
}

type planResponse struct {
	Plan           *Plan      `json:"plan"`
	OldVersion     *int64     `json:"old_version,omitempty"`
	OldExecuteAt   *time.Time `json:"old_execute_at,omitempty"`
	MigrationPhase Phase      `json:"migration_phase"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// ---- helpers ----

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("paymentplan: encode response: %v", err)
	}
}

func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrInvalidMerchantID), errors.Is(err, ErrInvalidBizNo),
		errors.Is(err, ErrInvalidAmount), errors.Is(err, ErrInvalidExecuteAt):
		status = http.StatusBadRequest
	case errors.Is(err, ErrPlanNotFound):
		status = http.StatusNotFound
	case errors.Is(err, ErrPlanExists), errors.Is(err, ErrPlanNotActive):
		status = http.StatusConflict
	}
	writeJSON(w, status, errorResponse{Error: err.Error()})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid JSON body: " + err.Error()})
		return false
	}
	return true
}

// ---- plan endpoints ----

func (a *API) handleSchedule(w http.ResponseWriter, r *http.Request) {
	var req scheduleRequest
	if !decode(w, r, &req) {
		return
	}
	plan, err := a.svc.Schedule(r.Context(), req.MerchantID, req.BizNo, req.AmountCents, req.ExecuteAt)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, planResponse{Plan: plan, MigrationPhase: a.cfg.Get().MigrationPhase})
}

func (a *API) handleReschedule(w http.ResponseWriter, r *http.Request) {
	var req rescheduleRequest
	if !decode(w, r, &req) {
		return
	}
	plan, oldVersion, oldExecuteAt, err := a.svc.Reschedule(r.Context(), req.MerchantID, req.BizNo, req.AmountCents, req.ExecuteAt)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, planResponse{
		Plan:           plan,
		OldVersion:     &oldVersion,
		OldExecuteAt:   &oldExecuteAt,
		MigrationPhase: a.cfg.Get().MigrationPhase,
	})
}

func (a *API) handleCancel(w http.ResponseWriter, r *http.Request) {
	var req cancelRequest
	if !decode(w, r, &req) {
		return
	}
	plan, err := a.svc.Cancel(r.Context(), req.MerchantID, req.BizNo)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, planResponse{Plan: plan, MigrationPhase: a.cfg.Get().MigrationPhase})
}

func (a *API) handleGet(w http.ResponseWriter, r *http.Request) {
	plan, err := a.svc.Get(r.Context(), r.URL.Query().Get("merchant_id"), r.URL.Query().Get("biz_no"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, planResponse{Plan: plan, MigrationPhase: a.cfg.Get().MigrationPhase})
}

func (a *API) handleLedger(w http.ResponseWriter, r *http.Request) {
	entries, err := a.svc.Ledger(r.Context(), r.URL.Query().Get("merchant_id"), r.URL.Query().Get("biz_no"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

// ---- admin endpoints ----

func (a *API) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	cfg := a.cfg.Get()
	writeJSON(w, http.StatusOK, map[string]any{
		"config":       cfg,
		"queue_depths": a.svc.hub.QueueDepths(cfg),
	})
}

func (a *API) handleReloadConfig(w http.ResponseWriter, r *http.Request) {
	cfg, err := a.cfg.Reload()
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	// Re-apply connection settings (no-op when endpoints are unchanged).
	if err := a.svc.hub.Rebuild(cfg); err != nil {
		writeJSON(w, http.StatusBadGateway, errorResponse{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"config": cfg})
}

type setPhaseRequest struct {
	Phase string `json:"phase"`
}

func (a *API) handleSetPhase(w http.ResponseWriter, r *http.Request) {
	var req setPhaseRequest
	if !decode(w, r, &req) {
		return
	}
	phase, err := ParsePhase(req.Phase)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	cfg, err := a.cfg.SetPhase(phase)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"config": cfg})
}

func (a *API) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
