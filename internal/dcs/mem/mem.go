// Package mem is an in-memory implementation of the dcs.Backend interface
// with etcd-like compare-and-swap semantics, key TTLs and a global revision
// counter. It exists so that the HA loop and the higher-level DCS behaviour
// can be tested without a real cluster: one mem.State simulates the content
// of the DCS and each mem.Store is one Patroni node's client connection to
// it. Store.Err simulates an unreachable DCS and Store.Now drives a fake
// clock for key expiration.
package mem

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kvaps-lab/patroni-go/internal/dcs"
)

// State is the shared content of a simulated DCS: one State per simulated
// cluster, one Store per simulated Patroni node connecting to it.
type State struct {
	mu    sync.Mutex
	index uint64
	nodes map[string]entry
}

type entry struct {
	value    string
	index    uint64
	ttl      int64 // seconds, 0 = no expiration
	expireAt time.Time
}

// NewState returns an empty simulated DCS.
func NewState() *State {
	return &State{nodes: map[string]entry{}}
}

// Store is an in-memory dcs.Backend. The zero value is not usable; construct
// with New.
type Store struct {
	state *State
	name  string
	paths dcs.Paths

	// Now returns the current time; defaults to time.Now. Tests replace it
	// with a fake clock to exercise key expiration. It must not be changed
	// concurrently with DCS operations.
	Now func() time.Time
	// Err, when non-nil, makes every operation fail, simulating an
	// inaccessible DCS. It must not be changed concurrently with DCS
	// operations.
	Err error

	mu           sync.Mutex
	ttl          time.Duration
	retryTimeout time.Duration
}

var _ dcs.Backend = (*Store)(nil)

// New returns a Store for the node name, operating on the given cluster
// paths within the shared state. A nil state creates a fresh one.
func New(state *State, name string, paths dcs.Paths) *Store {
	if state == nil {
		state = NewState()
	}
	return &Store{state: state, name: name, paths: paths, Now: time.Now}
}

func (s *Store) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// ctxErr reports context cancellation and the injected failure; like the
// catch_return_false_exception and catch_*_errors decorators of the upstream
// backends, ordinary operations convert it to false instead of raising.
func (s *Store) ctxErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.Err != nil {
		return fmt.Errorf("mem: %w", s.Err)
	}
	return nil
}

// purgeExpiredLocked drops expired keys; the state mutex must be held.
func (s *Store) purgeExpiredLocked() {
	now := s.now()
	for key, e := range s.state.nodes {
		if !e.expireAt.IsZero() && !now.Before(e.expireAt) {
			delete(s.state.nodes, key)
		}
	}
}

func (s *Store) sessionOf(e entry) dcs.Session {
	if e.ttl > 0 {
		return dcs.Session(strconv.FormatInt(e.ttl, 10))
	}
	return ""
}

// SetTTL implements dcs.Backend.
func (s *Store) SetTTL(ttl time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ttl = ttl
	return true
}

// TTL implements dcs.Backend.
func (s *Store) TTL() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ttl
}

// SetRetryTimeout implements dcs.Backend.
func (s *Store) SetRetryTimeout(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retryTimeout = d
}

// RetryTimeout implements dcs.Backend.
func (s *Store) RetryTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retryTimeout
}

// LoadCluster implements dcs.Backend. Unlike the ordinary operations, a
// failed load surfaces the error (as *dcs.Error from the client), like the
// DCSError raised upstream.
func (s *Store) LoadCluster(ctx context.Context) (dcs.Cluster, error) {
	if err := s.ctxErr(ctx); err != nil {
		return dcs.Cluster{}, err
	}
	st := s.state
	st.mu.Lock()
	defer st.mu.Unlock()
	s.purgeExpiredLocked()
	prefix := s.paths.Base + "/"
	nodes := map[string]dcs.Node{}
	for key, e := range st.nodes {
		if strings.HasPrefix(key, prefix) {
			nodes[strings.TrimPrefix(key, prefix)] = dcs.Node{
				Value:         e.value,
				ModifiedIndex: e.index,
				Session:       s.sessionOf(e),
			}
		}
	}
	return dcs.ClusterFromNodes(st.index, nodes)
}

// condition carries the CAS preconditions of a write or delete, mirroring the
// prevExist/prevValue/prevIndex parameters of the etcd v2 API.
type condition struct {
	prevExist *bool   // create-only (false) or update-only (true)
	prevValue *string // the current value must match
	prevIndex *uint64 // the current modification index must match
}

// write sets key to value, honoring the condition, and returns the new
// modification index.
func (s *Store) write(key, value string, ttl time.Duration, cond condition) (uint64, bool) {
	st := s.state
	st.mu.Lock()
	defer st.mu.Unlock()
	s.purgeExpiredLocked()
	cur, exists := st.nodes[key]
	if cond.prevExist != nil {
		if *cond.prevExist && !exists || !*cond.prevExist && exists {
			return 0, false
		}
	}
	if cond.prevValue != nil && (!exists || cur.value != *cond.prevValue) {
		return 0, false
	}
	if cond.prevIndex != nil && (!exists || cur.index != *cond.prevIndex) {
		return 0, false
	}
	st.index++
	e := entry{value: value, index: st.index}
	if ttl > 0 {
		e.ttl = int64(ttl / time.Second)
		e.expireAt = s.now().Add(ttl)
	}
	st.nodes[key] = e
	return st.index, true
}

// delete removes key when it exists and the condition holds.
func (s *Store) delete(key string, cond condition) bool {
	st := s.state
	st.mu.Lock()
	defer st.mu.Unlock()
	s.purgeExpiredLocked()
	cur, exists := st.nodes[key]
	if !exists {
		return false
	}
	if cond.prevValue != nil && cur.value != *cond.prevValue {
		return false
	}
	if cond.prevIndex != nil && cur.index != *cond.prevIndex {
		return false
	}
	delete(st.nodes, key)
	return true
}

// versionCondition converts an optional key version into a prevIndex
// precondition; an empty version means unconditional, an unparseable one
// never matches.
func versionCondition(version dcs.Version) (condition, bool) {
	if version == "" {
		return condition{}, true
	}
	v, err := strconv.ParseUint(string(version), 10, 64)
	if err != nil {
		return condition{}, false
	}
	return condition{prevIndex: &v}, true
}

// acquireLeaderLocked creates the leader key when it does not exist; the
// state mutex must be held. Like the etcd backend, the value is the node
// name and the key carries the configured TTL.
func (s *Store) acquireLeaderLocked() bool {
	st := s.state
	if _, exists := st.nodes[s.paths.Leader]; exists {
		return false
	}
	st.index++
	e := entry{value: s.name, index: st.index}
	if ttl := s.TTL(); ttl > 0 {
		e.ttl = int64(ttl / time.Second)
		e.expireAt = s.now().Add(ttl)
	}
	st.nodes[s.paths.Leader] = e
	return true
}

// AttemptToAcquireLeader implements dcs.Backend.
func (s *Store) AttemptToAcquireLeader(ctx context.Context) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	st := s.state
	st.mu.Lock()
	defer st.mu.Unlock()
	s.purgeExpiredLocked()
	return s.acquireLeaderLocked()
}

// TakeLeader implements dcs.Backend.
func (s *Store) TakeLeader(ctx context.Context) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	_, ok := s.write(s.paths.Leader, s.name, s.TTL(), condition{})
	return ok
}

// UpdateLeader implements dcs.Backend with the etcd semantics: the leader
// key is refreshed with a CAS on the owner name; when the key has
// disappeared it is re-acquired instead.
func (s *Store) UpdateLeader(ctx context.Context, _ dcs.Leader) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	st := s.state
	st.mu.Lock()
	defer st.mu.Unlock()
	s.purgeExpiredLocked()
	cur, exists := st.nodes[s.paths.Leader]
	if !exists {
		return s.acquireLeaderLocked()
	}
	if cur.value != s.name {
		return false
	}
	st.index++
	e := entry{value: s.name, index: st.index}
	if ttl := s.TTL(); ttl > 0 {
		e.ttl = int64(ttl / time.Second)
		e.expireAt = s.now().Add(ttl)
	}
	st.nodes[s.paths.Leader] = e
	return true
}

// DeleteLeader implements dcs.Backend: the leader key is removed only by its
// current owner (CAS on the node name).
func (s *Store) DeleteLeader(ctx context.Context, _ dcs.Leader) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	return s.delete(s.paths.Leader, condition{prevValue: &s.name})
}

// Initialize implements dcs.Backend.
func (s *Store) Initialize(ctx context.Context, createNew bool, sysid string) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	// prevExist = not create_new: a create races atomically, an update only
	// succeeds when the key already exists (used to store the system id).
	prevExist := !createNew
	_, ok := s.write(s.paths.Initialize, sysid, 0, condition{prevExist: &prevExist})
	return ok
}

// CancelInitialization implements dcs.Backend.
func (s *Store) CancelInitialization(ctx context.Context) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	return s.delete(s.paths.Initialize, condition{})
}

// DeleteCluster implements dcs.Backend.
func (s *Store) DeleteCluster(ctx context.Context) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	st := s.state
	st.mu.Lock()
	defer st.mu.Unlock()
	s.purgeExpiredLocked()
	prefix := s.paths.Base + "/"
	deleted := 0
	for key := range st.nodes {
		if strings.HasPrefix(key, prefix) {
			delete(st.nodes, key)
			deleted++
		}
	}
	return deleted > 0
}

// WriteLeaderOptime implements dcs.Backend.
func (s *Store) WriteLeaderOptime(ctx context.Context, lastLSN int64) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	_, ok := s.write(s.paths.LeaderOptime, strconv.FormatInt(lastLSN, 10), 0, condition{})
	return ok
}

// WriteStatus implements dcs.Backend.
func (s *Store) WriteStatus(ctx context.Context, value string) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	_, ok := s.write(s.paths.Status, value, 0, condition{})
	return ok
}

// WriteFailsafe implements dcs.Backend.
func (s *Store) WriteFailsafe(ctx context.Context, value string) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	_, ok := s.write(s.paths.Failsafe, value, 0, condition{})
	return ok
}

// SetFailoverValue implements dcs.Backend.
func (s *Store) SetFailoverValue(ctx context.Context, value string, version dcs.Version) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	cond, ok := versionCondition(version)
	if !ok {
		return false
	}
	_, ok = s.write(s.paths.Failover, value, 0, cond)
	return ok
}

// SetConfigValue implements dcs.Backend.
func (s *Store) SetConfigValue(ctx context.Context, value string, version dcs.Version) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	cond, ok := versionCondition(version)
	if !ok {
		return false
	}
	_, ok = s.write(s.paths.Config, value, 0, cond)
	return ok
}

// SetHistoryValue implements dcs.Backend.
func (s *Store) SetHistoryValue(ctx context.Context, value string) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	_, ok := s.write(s.paths.History, value, 0, condition{})
	return ok
}

// SetSyncStateValue implements dcs.Backend.
func (s *Store) SetSyncStateValue(ctx context.Context, value string, version dcs.Version) (dcs.Version, bool) {
	if s.ctxErr(ctx) != nil {
		return "", false
	}
	cond, ok := versionCondition(version)
	if !ok {
		return "", false
	}
	idx, ok := s.write(s.paths.Sync, value, 0, cond)
	if !ok {
		return "", false
	}
	return dcs.Version(strconv.FormatUint(idx, 10)), true
}

// DeleteSyncState implements dcs.Backend.
func (s *Store) DeleteSyncState(ctx context.Context, version dcs.Version) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	cond, ok := versionCondition(version)
	if !ok {
		return false
	}
	return s.delete(s.paths.Sync, cond)
}

// TouchMember implements dcs.Backend: the member key holds the JSON-encoded
// data and expires after the configured TTL.
func (s *Store) TouchMember(ctx context.Context, data map[string]any) bool {
	if s.ctxErr(ctx) != nil {
		return false
	}
	value, err := json.Marshal(data)
	if err != nil {
		return false
	}
	_, ok := s.write(s.paths.Member, string(value), s.TTL(), condition{})
	return ok
}

// Value returns the raw value and version stored at the absolute key; it
// exists for assertions in tests.
func (s *Store) Value(key string) (string, dcs.Version, bool) {
	st := s.state
	st.mu.Lock()
	defer st.mu.Unlock()
	s.purgeExpiredLocked()
	e, ok := st.nodes[key]
	if !ok {
		return "", "", false
	}
	return e.value, dcs.Version(strconv.FormatUint(e.index, 10)), true
}
