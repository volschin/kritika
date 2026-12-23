package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"github.com/home-operations/kritika/internal/hindsight"
	"github.com/home-operations/kritika/internal/jobs"
	"github.com/home-operations/kritika/internal/store"
)

const assistantRole = "assistant"

type Memory struct {
	river.WorkerDefaults[jobs.MemoryArgs]
	Base
}

func (b *Base) recordDismissal(ctx context.Context, tx pgx.Tx, pr *pullRequest, d store.Dismissal) error {
	if err := store.RecordDismissal(ctx, tx, d); err != nil {
		return err
	}
	b.queueMemory(ctx, tx, pr, jobs.MemoryArgs{Account: d.AccountID, Pull: pr.id, Fingerprint: d.Fingerprint, Comment: d.CommentID})
	return nil
}
func (b *Base) queueMemory(ctx context.Context, tx pgx.Tx, pr *pullRequest, a jobs.MemoryArgs) {
	if !b.Memory.Writes() || pr.repository != b.Memory.Repository {
		return
	}
	// Keep a queue failure out of the parent publication transaction.
	err := pgx.BeginFunc(ctx, tx, func(sub pgx.Tx) error {
		q, err := river.ClientFromContextSafely[pgx.Tx](ctx)
		if err != nil {
			return err
		}
		_, err = q.InsertTx(ctx, sub, a, &river.InsertOpts{Queue: jobs.QueueMemory, MaxAttempts: 6})
		return err
	})
	if err != nil {
		b.Logger.Warn("Hindsight event unavailable")
	}
}

func (w *Memory) Work(ctx context.Context, j *river.Job[jobs.MemoryArgs]) error {
	if !w.Memory.Writes() || time.Since(j.CreatedAt) > time.Hour {
		return river.JobCancel(errors.New("hindsight delivery disabled or expired"))
	}
	a := j.Args
	// A retry of a prior event must not be overtaken by a later head.
	var earlier bool
	err := w.Store.App().QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM river_job
 WHERE queue=$1 AND id<$2 AND state IN ('available','running','retryable','scheduled')
 AND args->>'Pull'=$3)`, jobs.QueueMemory, j.ID, a.Pull).Scan(&earlier)
	if err != nil {
		return err
	}
	if earlier {
		return river.JobSnooze(5 * time.Second)
	}
	var repoID string
	var number int
	var messages []hindsight.Message
	err = w.Store.WithAccount(ctx, a.Account, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT r.id,p.number
 FROM pull_requests p
 JOIN repositories r ON r.id=p.repository_id
 JOIN accounts ac ON ac.id=p.account_id
 WHERE p.id=$1
 AND r.name=$2
 AND ac.forge='github'
 AND NOT p.fork`,
			a.Pull,
			w.Memory.Repository).Scan(&repoID,
			&number)
		if err != nil {
			return err
		}
		if a.Closed {
			var merged bool
			var at time.Time
			var head string
			err = tx.QueryRow(ctx, `SELECT merged,closed_at,head_sha
 FROM pull_requests
 WHERE id=$1
 AND state='closed'`,
				a.Pull).Scan(&merged,
				&at,
				&head)
			if err != nil {
				return err
			}
			messages = []hindsight.Message{{ID: fmt.Sprintf("closed/%s/%d",
				head,
				at.UnixMicro()),
				Role: assistantRole,
				Content: fmt.Sprintf(
					"Observed PR closure at %s head=%s merged=%t. No finding is verified by closure.",
					at.UTC().Format(time.RFC3339),
					head,
					merged)}}
			return nil
		}
		if a.Review == "" {
			var source, reason string
			var at time.Time
			err = tx.QueryRow(ctx, `SELECT source,reason,created_at
 FROM dismissals
 WHERE pull_request_id=$1
 AND fingerprint=$2
 AND comment_id=$3`,
				a.Pull,
				a.Fingerprint,
				a.Comment).Scan(&source,
				&reason,
				&at)
			if err != nil {
				return err
			}
			// Do not forward the original thread or free-form user comments.
			if !hindsight.Safe(reason) {
				reason = ""
			}
			role := assistantRole
			if source == string(store.DismissedByCommand) {
				role = "user"
			}
			messages = []hindsight.Message{{ID: fmt.Sprintf("dismiss/%s/%d",
				a.Fingerprint,
				a.Comment),
				Role: role,
				Content: fmt.Sprintf(
					"Kritika observed dismissal %s at %s via %s. Unverified, not proof of error. %s",
					a.Fingerprint,
					at.UTC().Format(time.RFC3339),
					source,
					reason)}}
			return nil
		}
		v, err := store.FindReview(ctx, tx, a.Review)
		if err != nil {
			return err
		}
		if v.PullRequestID != a.Pull || v.Repository != w.Memory.Repository {
			return pgx.ErrNoRows
		}
		var partial bool
		var paths []string
		err = tx.QueryRow(ctx, `SELECT v.partial,c.changed_paths
 FROM reviews v
 JOIN runner_runs rr ON rr.review_id=v.id
 JOIN context_packs c ON c.runner_run_id=rr.id
 WHERE v.id=$1
 AND c.head_sha=v.head_sha
 ORDER BY c.created_at DESC LIMIT 1`,
			v.ID).Scan(&partial,
			&paths)
		if err != nil {
			return err
		}
		prior := ""
		if v.PriorReviewID != nil {
			prior = *v.PriorReviewID
		}
		prefix := "review/" + v.ID + "/"
		messages = append(messages,
			hindsight.Message{ID: prefix + "task",
				Role: "user",
				Content: fmt.Sprintf(
					"Review https://github.com/%s/pull/%d head=%s base=%s prior=%s partial=%t components=%v at=%s",
					v.Repository,
					v.Number,
					v.HeadSHA,
					v.MergeBaseSHA,
					prior,
					partial,
					hindsight.Components(paths),
					j.CreatedAt.UTC().Format(time.RFC3339))})
		findings, err := store.ListFindings(ctx, tx, a.Review)
		if err != nil {
			return err
		}
		if prior != "" && !partial {
			old, err := store.ListFindings(ctx, tx, prior)
			if err != nil {
				return err
			}
			for _, f := range old {
				if f.Status == store.FindingAddressed {
					messages = append(messages,
						hindsight.Message{ID: prefix + "addressed/" + f.ID,
							Role: assistantRole,
							Content: fmt.Sprintf(
								"Kritika currently marks prior finding %s addressed. This alone does not confirm a fix.",
								f.Fingerprint)})
				}
			}
		}
		messages = appendFindings(messages, prefix, findings)
		messages = append(messages,
			hindsight.Message{ID: prefix + "published",
				Role: assistantRole,
				Content: fmt.Sprintf(
					"Published %d findings. Absence does not prove remediation.", len(findings))})
		return nil
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return river.JobCancel(err)
	}
	if err != nil {
		return err
	}
	err = w.Memory.Append(ctx, repoID, number, messages)
	if errors.Is(err, hindsight.ErrRejected) {
		return river.JobCancel(err)
	}
	return err
}

func appendFindings(messages []hindsight.Message, prefix string, findings []store.FindingRow) []hindsight.Message {
	for _, f := range findings {
		if !hindsight.Safe(f.Path) || !hindsight.Safe(f.Title) {
			continue
		}
		var text strings.Builder
		fmt.Fprintf(&text, "Unverified Kritika finding %s %s:%d %s %s", f.Fingerprint, f.Path, f.Line, f.Severity, f.Title)
		for _, rule := range f.Rules {
			if hindsight.Safe(rule) {
				text.WriteString(" rule=" + rule)
			}
		}
		for _, s := range []string{f.Explanation, f.SuggestedFix} {
			if hindsight.Safe(s) {
				text.WriteString(" " + s)
			}
		}
		messages = append(messages, hindsight.Message{ID: prefix + f.ID, Role: assistantRole, Content: text.String()})
	}
	return messages
}
