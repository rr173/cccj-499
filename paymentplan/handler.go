package paymentplan

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/hibiken/asynq"
)

// DeductionHandler processes deduction candidate tasks. It is registered
// on the asynq servers of every active Redis side, so the same candidate
// may be delivered twice during dual-write; the PostgreSQL state
// transition in Store.Charge guarantees exactly one deduction per plan
// version regardless.
type DeductionHandler struct {
	store *Store
}

// NewDeductionHandler builds the handler.
func NewDeductionHandler(store *Store) *DeductionHandler {
	return &DeductionHandler{store: store}
}

// ProcessTask implements asynq.Handler.
func (h *DeductionHandler) ProcessTask(ctx context.Context, task *asynq.Task) error {
	if task.Type() != TaskTypeDeduct {
		return fmt.Errorf("paymentplan: unexpected task type %q", task.Type())
	}
	var p DeductPayload
	if err := json.Unmarshal(task.Payload(), &p); err != nil {
		// Undecodable payloads can never succeed; skip retries.
		return fmt.Errorf("paymentplan: decode payload: %w: %w", err, asynq.SkipRetry)
	}
	charged, err := h.store.Charge(ctx, p.MerchantID, p.BizNo, p.Version, p.ExecuteAt)
	if err != nil {
		// Transient PostgreSQL failure: let asynq retry with backoff.
		return err
	}
	if !charged {
		// The plan was cancelled, rescheduled, or already charged by a
		// duplicate candidate. This is the expected neutralization path,
		// not an error.
		log.Printf("paymentplan: candidate %s/%s v%d skipped (superseded or duplicate)",
			p.MerchantID, p.BizNo, p.Version)
		return nil
	}
	log.Printf("paymentplan: charged %s/%s v%d", p.MerchantID, p.BizNo, p.Version)
	return nil
}
