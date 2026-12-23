package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
)

// Only the authenticated report's committed context can select the query.
// A failed lookup must not invalidate an otherwise successful context report.
func (g *Server) memoryHints(w http.ResponseWriter, r *http.Request, c runReport) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var hints []string
	defer func() { w.Header().Set("Content-Type", "application/json"); _ = json.NewEncoder(w).Encode(hints) }()
	if !g.Memory.Reads() || r.URL.RawQuery != "" {
		return
	}
	var paths []string
	var reviewID string
	var number int
	err := g.Store.WithAccount(ctx, c.grant.AccountID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT v.id,p.number,(CASE WHEN cardinality(cp.delta_paths)>0
 THEN cp.delta_paths ELSE cp.changed_paths END) ||
cp.renamed_from
 FROM runner_runs rr JOIN context_packs cp ON cp.runner_run_id=rr.id
 JOIN reviews v ON v.id=rr.review_id JOIN pull_requests p ON p.id=v.pull_request_id
 JOIN repositories repo ON repo.id=p.repository_id JOIN accounts a ON a.id=p.account_id
 WHERE rr.id=$1 AND rr.finished_at IS NULL AND a.forge='github' AND repo.name=$2
 AND NOT p.fork AND NOT p.draft AND p.head_sha=v.head_sha AND cp.head_sha=v.head_sha
 AND coalesce(cp.skip_reason,'')=''`, c.grant.RunID, g.Memory.Repository).Scan(&reviewID, &number, &paths)
	})
	if err != nil {
		c.logger.Warn("memory context unavailable")
		return
	}
	if _, loaded := g.memoryReads.LoadOrStore(reviewID, true); loaded {
		return
	}
	time.AfterFunc(time.Hour, func() { g.memoryReads.Delete(reviewID) })
	hints = g.reviewHints(ctx, c, paths, number)
}

// The shadow measurement has no consumer in the runner. Let the report
// finish first and bound only the background call by the shadow deadline.
func (g *Server) reviewHints(ctx context.Context, c runReport, paths []string, number int) []string {
	shadow := g.Memory.Shadow()
	lookup := func(ctx context.Context) []string {
		start := time.Now()
		found, err := g.Memory.Recall(ctx, paths, number)
		c.logger.Info("review memory lookup", "elapsed", time.Since(start), "available", err == nil,
			"count", len(found), "shadow", shadow)
		if err != nil {
			return nil
		}
		return found
	}
	return dispatchHints(ctx, shadow, lookup)
}

func dispatchHints(ctx context.Context, shadow bool, lookup func(context.Context) []string) []string {
	if !shadow {
		return lookup(ctx)
	}
	go func() {
		background, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		lookup(background)
	}()
	return nil
}
