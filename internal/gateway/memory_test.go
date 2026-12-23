package gateway

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestShadowRecallSurvivesRunnerCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		started := time.Now()
		result := make(chan error, 1)
		hints := dispatchHints(ctx, true, func(bg context.Context) []string {
			time.Sleep(3 * time.Second)
			result <- bg.Err()
			return []string{"private"}
		})
		cancel()
		if len(hints) != 0 || time.Since(started) != 0 {
			t.Fatal("shadow recall blocked the runner or returned hints")
		}
		if err := <-result; err != nil {
			t.Fatalf("background recall stopped early: %v", err)
		}
	})
}
