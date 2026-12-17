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
	busy    bool
}

func newUploadStateCache() *uploadStateCache {
	return &uploadStateCache{states: make(map[string]*uploadStateEntry)}
}

// acquire hands out the task state for an upload identified by key.
//
// A free cached state is handed out and marked busy. If the entry is
// already busy — a previous upload of the same file still in flight, e.g.
// a task retry racing the original — a standalone fresh state is returned
// instead and deliberately not cached: sharing one state across
// concurrent goroutines mixes their server-side chunk tasks AND caused
// fatal concurrent-map-write crashes (Go kills the whole process for
// that). With distinct uniqueIds the two uploads stay independent.
func (c *uploadStateCache) acquire(key string) *wopan.Upload2CState {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gcLocked()
	e, ok := c.states[key]
	if ok && time.Since(e.created) > uploadStateTTL {
		delete(c.states, key)
		ok = false
	}
	if ok {
		if e.busy {
			return &wopan.Upload2CState{}
		}
		e.busy = true
		return e.state
	}
	st := &wopan.Upload2CState{}
	c.states[key] = &uploadStateEntry{state: st, created: time.Now(), busy: true}
	return st
}

// release marks the in-flight upload finished. On success the state is
// dropped (the file is stored); on failure it stays available so the next
// attempt resumes from the confirmed chunks.
func (c *uploadStateCache) release(key string, success bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if success {
		delete(c.states, key)
		return
	}
	if e, ok := c.states[key]; ok {
		e.busy = false
	}
}

func (c *uploadStateCache) gcLocked() {
	for k, e := range c.states {
		if time.Since(e.created) > uploadStateTTL {
			delete(c.states, k)
		}
	}
}
