package runner

import (
	"strings"
	"testing"
)

func TestReviewMemoryBudget(t *testing.T) {
	hints := []string{"[a] internal/store/file", "[b] internal/runner/file"}
	paths := []string{"internal/store/a.go"}
	got := withMemory("base", hints, paths, 1000)
	if !strings.Contains(got, "[a]") || strings.Contains(got, "[b]") || withMemory("base", hints, paths, 1) != "base" {
		t.Fatal(got)
	}
}
