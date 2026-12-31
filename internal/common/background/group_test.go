package background

import (
	"context"
	"testing"
	"time"
)

func TestWaitLetsWorkFinish(t *testing.T) {
	var g Group
	finished := false
	g.Go(func() {
		time.Sleep(50 * time.Millisecond)
		finished = true
	})
	g.Wait(context.Background())
	if !finished {
		t.Fatal("Wait вернулся раньше, чем закончилась работа")
	}
}

func TestWaitIsBounded(t *testing.T) {
	var g Group
	release := make(chan struct{})
	defer close(release)
	g.Go(func() { <-release })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	g.Wait(ctx)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("остановка заняла %v", d)
	}
}
