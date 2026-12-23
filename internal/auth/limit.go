package auth

import (
	"sync"
	"time"
)

const (
	lockFor      = 15 * time.Minute
	userFailures = 10
	// Higher than per user: behind a reverse proxy everyone shares the proxy's address.
	addrFailures = 50
)

// limiter counts failed sign-ins per key.
// shortcut: kept in memory, so a restart forgets them; store them if restarts become a way around.
type limiter struct {
	mu   sync.Mutex
	keys map[string]*failures
}

type failures struct {
	count int
	until time.Time // the count is forgotten after this
}

// attempt counts a sign-in as failed before the password is checked, so that many at once
// cannot all slip under the limit. It reports false, counting nothing, when the key is locked.
func (l *limiter) attempt(key string, max int, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.keys == nil {
		l.keys = map[string]*failures{}
	}
	f := l.keys[key]
	if f != nil && !now.Before(f.until) {
		f = nil
	}
	if f == nil {
		// Made-up usernames must not grow the map for ever.
		if len(l.keys) >= 10_000 {
			for k, old := range l.keys {
				if !now.Before(old.until) || old.count < 3 {
					delete(l.keys, k)
				}
			}
		}
		f = &failures{}
		l.keys[key] = f
	}
	if f.count >= max {
		return false
	}
	f.count++
	f.until = now.Add(lockFor)
	return true
}

// forgive takes back one attempt, for a sign-in that worked.
func (l *limiter) forgive(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.keys[key]; f != nil && f.count > 0 {
		f.count--
	}
}

func (l *limiter) reset(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.keys, key)
}
