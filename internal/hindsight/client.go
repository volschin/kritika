// Package hindsight connects the controller to a single operator-selected bank.
// No credentials or arbitrary search endpoint are passed to review jobs.
package hindsight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Client struct {
	Repository                     string
	endpoint, appendKey, recallKey string
	shadow                         bool
	http                           *http.Client
}

func Load() (*Client, error) {
	endpoint := os.Getenv("KRITIKA_HINDSIGHT_URL")
	if endpoint == "" {
		return nil, nil
	}
	u, err := url.Parse(endpoint)
	repo := os.Getenv("KRITIKA_HINDSIGHT_REPOSITORY")
	mode := os.Getenv("KRITIKA_HINDSIGHT_RECALL")
	if err != nil ||
		u.Scheme != "https" ||
		u.Host == "" ||
		u.User != nil ||
		u.RawQuery != "" ||
		u.Fragment != "" ||
		!regexp.MustCompile(`^[\w.-]+/[\w.-]+$`).MatchString(repo) ||
		!slices.Contains([]string{"", "shadow", "review"}, mode) {
		return nil, errors.New("invalid Hindsight controller settings")
	}
	c := &Client{Repository: repo,
		endpoint:  strings.TrimRight(endpoint, "/"),
		appendKey: os.Getenv("KRITIKA_HINDSIGHT_APPEND_KEY"),
		shadow:    mode == "shadow",
		http: &http.Client{Timeout: 30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if mode != "" {
		c.recallKey = os.Getenv("KRITIKA_HINDSIGHT_RECALL_KEY")
		if c.recallKey == "" || c.recallKey == c.appendKey {
			return nil, errors.New("hindsight recall needs a distinct key")
		}
	}
	return c, nil
}
func (c *Client) Writes() bool { return c != nil && c.appendKey != "" }
func (c *Client) Reads() bool  { return c != nil && c.recallKey != "" }
func (c *Client) Shadow() bool { return c.shadow }

var ErrRejected = errors.New("hindsight rejected request")

func (c *Client) post(ctx context.Context, path, key string, data, out any) error {
	if strings.HasPrefix(path, "/sessions/") {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	body, err := json.Marshal(data)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, bytes.NewReader(body))
	if err != nil {
		return errors.New("invalid Hindsight request")
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return errors.New("hindsight transport unavailable")
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		if res.StatusCode < 500 && res.StatusCode != 429 && res.StatusCode != 408 {
			return fmt.Errorf("%w (%d)", ErrRejected, res.StatusCode)
		}
		return fmt.Errorf("hindsight unavailable (%d)", res.StatusCode)
	}
	if out != nil {
		if json.NewDecoder(io.LimitReader(res.Body, 128<<10)).Decode(out) != nil {
			return errors.New("invalid recall response")
		}
	}
	return nil
}

type Message struct {
	ID      string `json:"id"`
	Role    string `json:"role"`
	Content string `json:"content"`
}

func (c *Client) Append(ctx context.Context, repoID string, number int, msg []Message) error {
	if !c.Writes() || len(msg) == 0 {
		return nil
	}
	id := uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("https://github.com/kritika/session/%s/%d", repoID, number)))
	session := map[string]any{
		"document": true, "thoughts": false, "index_tool_output": false, "observation_scopes": "shared",
		"tags": []string{"producer:kritika", "repo:" + c.Repository, fmt.Sprintf("pr:%d", number)},
	}
	// Hindsight accepts at most 500 messages. Keep one turn across batches.
	for len(msg) > 0 {
		n := min(500, len(msg))
		err := c.post(ctx, "/sessions/"+id.String(), c.appendKey, map[string]any{
			"session": session, "messages": msg[:n], "turn_end": n == len(msg),
		}, nil)
		if err != nil {
			return err
		}
		msg = msg[n:]
	}
	return nil
}

var unsafe = regexp.MustCompile("(?i)(-----BEGIN|authorization|bearer[ :]|password|private[_ -]?key|" +
	"client[_ -]?secret|secret[ :=]|access[_ -]?key|api[_-]?key|credential|token[ :=]|" +
	"gh[pousr]_|github_pat_|sk-|://[^ ]+@|[A-Za-z0-9+/=_-]{48,}|\\x60\\x60\\x60|[\\r\\n])")

func Safe(s string) bool { return len(s) <= 1200 && !unsafe.MatchString(s) }

var pathPattern = regexp.MustCompile(`^[a-zA-Z0-9_./-]{1,180}$`)

func Components(paths []string) []string {
	var result []string
	for _, p := range paths {
		if !pathPattern.MatchString(p) || !Safe(p) || strings.Contains(p, "..") || strings.HasPrefix(p, "/") {
			continue
		}
		parts := strings.Split(p, "/")
		if len(parts) < 2 {
			continue
		}
		n := min(2, len(parts)-1)
		if strings.HasPrefix(p, "kubernetes/apps/") && len(parts) > 4 {
			n = 4
		}
		part := strings.Join(parts[:n], "/")
		if !slices.Contains(result, part) {
			result = append(result, part)
		}
		if len(result) == 12 {
			break
		}
	}
	return result
}
func (c *Client) Recall(ctx context.Context, paths []string, number int) ([]string, error) {
	components := Components(paths)
	if !c.Reads() || len(components) == 0 {
		return nil, nil
	}
	var response struct {
		Results []struct {
			Text     string
			Document string `json:"document_id"`
			Tags     []string
			Proof    int `json:"proof_count"`
			Type     string
		}
	}
	err := c.post(ctx, "/memories/recall",
		c.recallKey, map[string]any{
			"query": c.Repository + " " + strings.Join(components, " ") +
				" operational constraints, incidents, decisions, exceptions",
			"max_tokens": 600,
			"budget":     "low",
			"types":      []string{"world", "experience", "observation"}},
		&response)
	if err != nil {
		return nil, err
	}
	var hints []string
	for _, r := range response.Results {
		// A previous review is a lead only when consolidated with other
		// evidence. Never feed an individual bot assertion back into a review.
		if slices.Contains(r.Tags, fmt.Sprintf("pr:%d", number)) {
			continue
		}
		reviewSource := slices.Contains(r.Tags, "producer:kritika")
		if reviewSource && (r.Type != "observation" || r.Proof < 2) {
			continue
		}
		if r.Document == "" || !Safe(r.Document) || !Safe(r.Text) {
			continue
		}
		for _, part := range components {
			if strings.Contains(r.Text, part+"/") || strings.Contains(r.Text, " "+part+" ") {
				hints = append(hints, "["+r.Document+"] "+r.Text)
				break
			}
		}
		if len(hints) == 3 {
			break
		}
	}
	return hints, nil
}
