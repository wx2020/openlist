package template

import (
	"sync"
	"time"

	"github.com/OpenListTeam/wopan-sdk-go"
)

// uploadStateTTL bounds how long an in-flight upload task is kept for
// resume. It must be well below the server-side task retention, which is
// undocumented; the SDK conservatively refuses to resume states older
// than its own (shorter) TTL anyway.
const uploadStateTTL = 6 * time.Hour

// uploadStateCache keeps per-file upload task state so that a failed
// upload resumes from the last confirmed chunk instead of restarting.
//
// The key property comes from the wopan upload2C protocol (verified
// against the live service on 2026-12-16): the server assembles a file
// from chunks sharing a uniqueId, and re-sending an already received
// partIndex with the same uniqueId is idempotent (code 0000). Therefore
// reusing Upload2CState.UniqueID across OpenList's upload-task retries
// turns every retry into a chunk-level resume, and one flaky 8MB chunk
// no longer costs the whole file.
//
// The cache is keyed by "dstDirID|fileName|size|shortHash" and is
// in-memory only: OpenList's upload task itself is not restart-safe (the
// stream cannot be serialized), so cross-process persistence would never
// be consulted.
type uploadStateCache struct {
	mu     sync.Mutex
	states map[string]*uploadStateEntry
}

type uploadStateEntry struct {
	state   *wopan.Upload2CState
	created time.Time
}

func newUploadStateCache() *uploadStateCache {
	return &uploadStateCache{states: make(map[string]*uploadStateEntry)}
}

func (c *uploadStateCache) get(key string) *wopan.Upload2CState {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.states[key]
	if !ok {
		return nil
	}
	if time.Since(e.created) > uploadStateTTL {
		delete(c.states, key)
		return nil
	}
	return e.state
}

func (c *uploadStateCache) put(key string, st *wopan.Upload2CState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gcLocked()
	c.states[key] = &uploadStateEntry{state: st, created: time.Now()}
}

func (c *uploadStateCache) complete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.states, key)
}

func (c *uploadStateCache) gcLocked() {
	for k, e := range c.states {
		if time.Since(e.created) > uploadStateTTL {
			delete(c.states, k)
		}
	}
}
