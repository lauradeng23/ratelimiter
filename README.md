# ratelimiter

A Go token bucket rate limiter with `Allow()` for non-blocking checks and `Wait()` for blocking until a token is available. No external dependencies, no background goroutines.

---

## Algorithm: Token Bucket

A bucket holds up to `maxTokens` tokens and refills at a constant rate (`limit / window`). Each operation consumes one token. If the bucket has a token, the operation is permitted; if empty, it is denied or the caller waits.

Refill is lazy. Instead of a background goroutine dripping tokens on a timer, tokens are calculated on demand at the moment of each call using elapsed time since the last operation:

```
new_tokens = elapsed_seconds × refill_rate
```

This is mathematically identical to a real-time drip. The bucket state is updated under a lock at call time. No goroutine, no cleanup required.

---

## Why Token Bucket

**I chose to implement Token Bucket because both `Allow()` and `Wait()` are exact, O(1), and semantically correct.**

Alternatives considered:

- **Fixed window** — Simple, but worst case scenario when the window resets, every goroutine wakes up simultaneously and tries to grab a slot. We can't have this in a library because if someone sets it to 50 requests per minute, they can actually get 100 in a 2 second window on the boundary of the windows. 
- **Sliding window log** — We won't have the boundary bursts, but we are storing a timestamp for every single request. That's a lot of memory. `Wait()` requires scanning the log to find when the oldest entry expires, so we would need to maintain/scan a sorted log which adds unnecessary complexity.
- **Sliding window counter** — Here we solve the memory problem because we only store two counters (current window count and prev window count) but it's an approximation. rate = prev_count x (1 - elapsed_ratio) + curr_count. We can't calculate a precise sleep duration for `Wait()` based on an approximation. 
- **Leaky bucket** — This one is pretty good. `Wait()` is handled well because requests queue and drain at a fixed rate so we can calculate when the queued request will be processed. However, semantically, `Allow()` is a bit off because every request joins a queue so the question is not "should this request be allowed" (yes, eventually, if the queue had space) but rather "when will my request be processed?" and `Allow()` is supposed to check and return immediately.

**Token bucket** doesn't have a queue. There's no "eventually". A token either exists (consume and go) or it doesn't. `Wait()` is clean too, at any moment we know how many tokens are in the bucket and the refill rate so we can sleep for a precise duration, wake up and take the token. 

---

## Use Cases

This works well for any scenario where short bursts are acceptable but sustained throughput needs to be bounded.

- API rate limiting: a client can burst a few requests quickly, but can't hammer the server indefinitely. 
- Login / auth endpoints: allow a few quick attempts (typos happen) but prevent brute force over time.
- Background job processing: worker pulling tasks from a queue, want it to process quickly but not overwhelm a downstream database

Not good for anything requiring perfectly smooth, evenly spaced output (leaky bucket is better here), or any
distributed systems since our implementation is in-memory so it can't coordinate across machines.

---

## Design Decisions

- **`float64` for token count** — Tokens don't always refill in whole numbers between calls, so having them as integers would require rounding and cause rate drift under high traffic
- **Lazy refill, no background goroutine** — Limiters can be created and discarded freely with no cleanup. The hot path is a time check and arithmetic under a lock
- **Single `sync.Mutex`** — Protect tokens and lastRefill so they don’t get updated at the same time by multiple goroutines. The locked section is really small, so contention shouldn’t be a big issue
- **`refill()` as a private helper** — Both `Allow()` and `Wait()` share the same refill logic so keeping it extracted avoids duplication 
- **Bucket starts full** — Bucket starts full so it can handle requests right away. Starting empty would unnecessarily delay the first set of requests

---

## Trade-offs & Limitations

- Burst is intentional. Token bucket lets you accumulate tokens and spend them all at once. If we need perfectly smooth output, we would use leaky bucket instead. But for a general-purpose library that is seems a bit restrictive. 
- `Wait()` wakes up with some jitter. We calculate the exact sleep duration, but OS scheduling doesn't guarantee millisecond precision. Good enough for rate limiting but not good enough for a real time system.
- In-memory, single-process only. If we need to share rate limit state across machines, we'd need something like Redis with atomic operations. Figured that's a different problem and didn't want to pull in that complexity here.
- No per-key limiting built in. If we want per-user or per-IP limiting, we'd need to create one limiter per identity and manage the map.

---

## Assumptions

- One token is one operation. No weighting.
- Burst capacity is always `maxTokens`. Max tokens is already our burst ceiling.

---

## Usage

```go
// 100 requests per second
rl := ratelimiter.New(100, time.Second)

// non-blocking check
if rl.Allow() {
    // permitted
}

// block until token available or context expires
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

if err := rl.Wait(ctx); err != nil {
    return err // timed out or cancelled
}

// independent limiters 
apiLimiter   := ratelimiter.New(100, time.Second)
loginLimiter := ratelimiter.New(5, time.Minute)
```

---

## Running Tests

```bash
go test ./...
go test -race ./...  # for the last two concurrent tests
```