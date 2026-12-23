//go:build integration

package worker

import (
	"encoding/json"
	"testing"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/home-operations/kritika/internal/hindsight"
	"github.com/home-operations/kritika/internal/jobs"
)

func TestHindsightPublication(t *testing.T) {
	h := newAgenticHarness(t, 1789)
	t.Setenv("KRITIKA_HINDSIGHT_URL", "https://127.0.0.1:1")
	t.Setenv("KRITIKA_HINDSIGHT_REPOSITORY", "acme/widgets")
	t.Setenv("KRITIKA_HINDSIGHT_APPEND_KEY", "test")
	t.Setenv("KRITIKA_HINDSIGHT_RECALL", "")
	client, err := hindsight.Load()
	if err != nil {
		t.Fatal(err)
	}
	h.review.Memory = client
	job := queuedOutcomeReview(t, h)
	h.sm.reset(scriptSubmit)
	if err := h.workStages(t, h.ctx, h.review, job); err != nil {
		t.Fatal(err)
	}
	var args []byte
	row := &rivertype.JobRow{}
	if err := h.st.App().QueryRow(h.ctx, `SELECT args,created_at
 FROM river_job
 WHERE kind='hindsight_append'
 AND args->>'Account'=$1
 ORDER BY id DESC LIMIT 1`,
		h.account.ID()).Scan(&args,
		&row.CreatedAt); err != nil {
		t.Fatal(err)
	}
	j := &river.Job[jobs.MemoryArgs]{JobRow: row}
	if err := json.Unmarshal(args, &j.Args); err != nil {
		t.Fatal(err)
	}
	if j.Args.Review == "" {
		t.Fatal("missing review")
	}
	// Delivery fails independently after loading the committed publication.
	w := &Memory{Base: h.review.Base}
	if err := w.Work(h.ctx, j); err == nil || err.Error() != "hindsight transport unavailable" {
		t.Fatalf("expected offline delivery, got %v", err)
	}
}
