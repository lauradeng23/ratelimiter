package ratelimiter

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestAllow_DrainsBucket(t *testing.T) {
	rl := New(5, time.Second)

	for i := 1; i <= 5; i++ {
		if !rl.Allow() {
			t.Errorf("call %d: expected true, got false", i)
		}
	}

	if rl.Allow() {
		t.Error("expected false after bucket emptied")
	}
}

func TestAllow_Refills(t *testing.T) {
	rl := New(1, time.Second)

	if !rl.Allow() {
		t.Fatal("expected first Allow() to return true")
	}
	if rl.Allow() {
		t.Error("expected false immediately after emptying bucket")
	}

	// slight buffer past the 1s refill interval
	time.Sleep(1100 * time.Millisecond)

	if !rl.Allow() {
		t.Error("expected true after refill")
	}
}

func TestWait_BlocksWhenEmpty(t *testing.T) {
	rl := New(1, time.Second)

	if !rl.Allow() {
		t.Fatal("expected Allow() to return true")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()

	done := make(chan error, 1)
	go func() {
		done <- rl.Wait(ctx)
	}()

	err := <-done
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Wait() returned unexpected error: %v", err)
	}
	if elapsed < 900*time.Millisecond {
		t.Errorf("Wait() returned too early: elapsed %v, expected at least 900ms", elapsed)
	}
}

func TestWait_Immediate(t *testing.T) {
	rl := New(5, time.Second)
	start := time.Now()

	if err := rl.Wait(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Errorf("Wait() took too long: %v", elapsed)
	}
}

func TestWait_CancelledContext(t *testing.T) {
	rl := New(1, time.Second)

	if !rl.Allow() {
		t.Fatal("expected Allow() to return true")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := rl.Wait(ctx)
	elapsed := time.Since(start)

	if err == nil {
		t.Error("expected error from cancelled context, got nil")
	}
	if elapsed > 50*time.Millisecond {
		t.Errorf("Wait() took too long with cancelled context: %v", elapsed)
	}
}

func TestWait_Timeout(t *testing.T) {
	rl := New(1, time.Minute)

	if !rl.Allow() {
		t.Fatal("expected Allow() to return true")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := rl.Wait(ctx)
	elapsed := time.Since(start)

	if err == nil {
		t.Error("expected error after context timeout, got nil")
	}
	if elapsed < 200*time.Millisecond {
		t.Errorf("Wait() returned before context timeout: %v", elapsed)
	}
}

func TestInstances_AreIndependent(t *testing.T) {
	rl1 := New(1, time.Second)
	rl2 := New(10, time.Second)

	if !rl1.Allow() {
		t.Fatal("expected true")
	}
	if rl1.Allow() {
		t.Error("rl1: expected false after exhausting single token")
	}
	if !rl2.Allow() {
		t.Error("rl2: expected true, limiters are independent")
	}
}

func TestAllow_Concurrent(t *testing.T) {
	rl := New(100, time.Second)

	var (
		mu      sync.Mutex
		allowed int
		wg      sync.WaitGroup
	)

	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rl.Allow() {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	if allowed != 100 {
		t.Errorf("expected exactly 100 allowed, got %d", allowed)
	}
}

func TestWait_Concurrent(t *testing.T) {
	rl := New(10, time.Second)

	var wg sync.WaitGroup
	errors := make(chan error, 10)

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			errors <- rl.Wait(ctx)
		}()
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		if err != nil {
			t.Errorf("Wait() returned unexpected error: %v", err)
		}
	}
}

func BenchmarkAllow_Singular(b *testing.B) {
	rl := New(b.N, time.Second)

	b.ResetTimer()

	for range b.N {
		rl.Allow()
	}

}

func BenchmarkAllow_Concurrent(b *testing.B) {
	rl := New(b.N*100, time.Second)
	b.ResetTimer()

	start := make(chan struct{})
	var wg sync.WaitGroup

	for range 100 { // spawn exactly 100 goroutines, once
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range b.N { // each goroutine runs the full b.N iterations
				rl.Allow()
			}
		}()
	}

	close(start)
	wg.Wait()
}
