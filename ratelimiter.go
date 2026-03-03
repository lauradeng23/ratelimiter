package ratelimiter

import (
	"context"
	"sync"
	"time"
)

type RateLimiter struct {
	tokens     float64
	maxTokens  float64
	refillRate float64
	lastRefill time.Time
	mu         sync.Mutex
}

func New(limit int, window time.Duration) *RateLimiter {
	max := float64(limit)
	return &RateLimiter{
		tokens:     max,
		maxTokens:  max,
		refillRate: float64(limit) / window.Seconds(),
		lastRefill: time.Now(),
	}
}

func (rl *RateLimiter) refill() {
	elapsed := time.Since(rl.lastRefill)
	rl.tokens += elapsed.Seconds() * rl.refillRate
	if rl.tokens > rl.maxTokens {
		rl.tokens = rl.maxTokens
	}
	rl.lastRefill = time.Now()
}

func (rl *RateLimiter) Allow() bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.refill()
	if rl.tokens >= 1.0 {
		rl.tokens -= 1.0
		return true
	}
	return false
}

func (rl *RateLimiter) Wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		rl.mu.Lock()
		rl.refill()
		if rl.tokens >= 1.0 {
			rl.tokens -= 1.0
			rl.mu.Unlock()
			return nil
		}
		waitDuration := time.Duration((1.0 - rl.tokens) / rl.refillRate * float64(time.Second))
		rl.mu.Unlock()

		timer := time.NewTimer(waitDuration)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}
