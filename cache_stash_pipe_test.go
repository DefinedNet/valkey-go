package valkey

import (
	"context"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

// A value attached with CachePut on the result of a cache *miss* must be visible
// to subsequent cache *hits*. The store installs a stash on Update, but the
// goroutine that performed the fetch is handed the raw server reply, not the
// stored entry; pipe.go shares one stash pointer between the two so the CachePut
// lands. Without that, a CachePut right after a miss is dropped (nil stash) and
// the caller re-parses the same response on the very next hit.
func TestClientSideCachingStashSurvivesMiss(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())
	p, mock, cancel, _ := setup(t, ClientOption{})
	defer cancel()

	expectCSC := func(ttl int64, resp string) {
		mock.Expect("CLIENT", "CACHING", "YES").
			Expect("MULTI").
			Expect("PTTL", "a").
			Expect("GET", "a").
			Expect("EXEC").
			ReplyString("OK").
			ReplyString("OK").
			ReplyString("OK").
			ReplyString("OK").
			Reply(slicemsg('*', []ValkeyMessage{
				{typ: ':', intlen: ttl},
				strmsg('+', resp),
			}))
	}
	invalidateCSC := func(keys ValkeyMessage) {
		mock.Expect().Reply(slicemsg('>', []ValkeyMessage{
			strmsg('+', "invalidate"), keys,
		}))
	}
	get := func() ValkeyResult {
		return p.DoCache(context.Background(), Cacheable(cmds.NewCompleted([]string{"GET", "a"})), 10*time.Second)
	}
	str := func(r ValkeyResult) string {
		m, _ := r.ToMessage()
		return m.string()
	}

	// ---- miss: server fetch, then stash a "decoded" value on the result ----
	go func() { expectCSC(-1, "1") }()
	miss := get()
	if miss.IsCacheHit() {
		t.Fatal("first read should be a cache miss")
	}
	if miss.CacheGet() != nil {
		t.Fatal("a freshly-filled entry should start with an empty stash")
	}
	miss.CachePut("decoded-1")

	// ---- hit: the stash put on the MISS result must be visible here ----
	hit := get()
	if !hit.IsCacheHit() {
		t.Fatal("second read should be a cache hit")
	}
	if got := hit.CacheGet(); got != "decoded-1" {
		t.Fatalf("stash from the miss was lost: CacheGet() = %v, want %q", got, "decoded-1")
	}

	// ---- coherence: a refill after invalidation starts with a FRESH stash ----
	invalidateCSC(slicemsg('*', []ValkeyMessage{strmsg('+', "a")}))
	go func() { expectCSC(-1, "2") }()
	var refill ValkeyResult
	deadline := time.Now().Add(2 * time.Second)
	for {
		refill = get()
		if str(refill) == "2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for invalidation to land")
		}
	}
	if refill.CacheGet() != nil {
		t.Fatal("after invalidation, the refilled entry must start empty (no stale decode carried over)")
	}
}
