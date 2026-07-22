package predictivecache

import (
	"strings"
	"sync"
)

type tableVersionStore struct {
	mu       sync.RWMutex
	versions map[string]uint64
}

func newTableVersionStore() *tableVersionStore {
	return &tableVersionStore{versions: make(map[string]uint64)}
}

func (s *tableVersionStore) snapshot(tables []string) map[string]uint64 {
	keys := expandTableVersionKeys(tables)
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := make(map[string]uint64, len(keys))
	for _, key := range keys {
		snapshot[key] = s.versions[key]
	}
	return snapshot
}

func (s *tableVersionStore) increment(tables []string) {
	keys := expandTableVersionKeys(tables)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		s.versions[key]++
	}
}

func (s *tableVersionStore) matches(snapshot map[string]uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for table, version := range snapshot {
		if s.versions[table] != version {
			return false
		}
	}
	return true
}

func (s *tableVersionStore) all() map[string]uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	versions := make(map[string]uint64, len(s.versions))
	for table, version := range s.versions {
		versions[table] = version
	}
	return versions
}

func (s *tableVersionStore) restore(versions map[string]uint64) {
	cloned := make(map[string]uint64, len(versions))
	for table, version := range versions {
		if table != "" {
			cloned[table] = version
		}
	}
	s.mu.Lock()
	s.versions = cloned
	s.mu.Unlock()
}

func expandTableVersionKeys(tables []string) []string {
	seen := make(map[string]struct{}, len(tables)*2)
	for _, table := range tables {
		table = strings.TrimSpace(table)
		if table == "" {
			continue
		}
		seen[table] = struct{}{}
		if dot := strings.LastIndexByte(table, '.'); dot >= 0 && dot+1 < len(table) {
			seen[table[dot+1:]] = struct{}{}
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	return keys
}
