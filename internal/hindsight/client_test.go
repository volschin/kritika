package hindsight

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestReviewSession(t *testing.T) {
	var paths []string
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.RawQuery != "" {
			t.Error("wrong request")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/recall") {
			if r.Header.Get("Authorization") != "Bearer read" || body["max_tokens"] != float64(600) || body["tags"] != nil {
				t.Error("recall scope")
			}
			_, _ = w.Write([]byte(`{"results":[{"text":"kubernetes/apps/ai/example/ wrong","tags":["producer:kritika"],"document_id":"mine"},{"text":"unrelated","document_id":"other"},{"text":"kubernetes/apps/ai/example/ relevant","document_id":"another-project"},{"text":"kubernetes/apps/ai/example/ no source"}]}`))
			return
		}
		if r.Header.Get("Authorization") != "Bearer write" || body["turn_end"] != true {
			t.Error("append scope")
		}
		session := body["session"].(map[string]any)
		if session["thoughts"] != false || session["document"] != true || session["observation_scopes"] != "shared" {
			t.Error("wrong settings")
		}
		paths = append(paths, r.URL.Path)
		if len(paths) == 1 {
			w.WriteHeader(429)
		}
	}))
	defer s.Close()
	t.Setenv("KRITIKA_HINDSIGHT_URL", s.URL+"/v1/default/banks/test")
	t.Setenv("KRITIKA_HINDSIGHT_APPEND_KEY", "write")
	t.Setenv("KRITIKA_HINDSIGHT_RECALL_KEY", "read")
	t.Setenv("KRITIKA_HINDSIGHT_REPOSITORY", "acme/widgets")
	t.Setenv("KRITIKA_HINDSIGHT_RECALL", "shadow")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	c.http = s.Client()
	for i, n := range []int{1, 1, 2} {
		err := c.Append(t.Context(), "repo", n, []Message{{"a", "assistant", "example"}})
		if (i == 0) != (err != nil) || errors.Is(err, ErrRejected) {
			t.Fatal(err)
		}
	}
	if len(paths) != 3 || paths[0] != paths[1] || paths[1] == paths[2] {
		t.Fatal(paths)
	}
	hints, err := c.Recall(t.Context(), []string{"kubernetes/apps/ai/example/app/file.yaml"}, 1)
	if err != nil || !reflect.DeepEqual(hints, []string{"[another-project] kubernetes/apps/ai/example/ relevant"}) {
		t.Fatal(hints, err)
	}
}
func TestExcludeUnsafe(t *testing.T) {
	for _, s := range []string{"password: test", "Bearer example", "fragment\nmore", "github_pat_example"} {
		if Safe(s) {
			t.Error("unsafe field")
		}
	}
}
