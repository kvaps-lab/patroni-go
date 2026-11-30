package dcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// Error reports that the DCS is inaccessible or unable to process requests.
// It mirrors Patroni's DCSError: operations that fail because of CAS
// preconditions or missing keys return false instead, only communication
// failures surface as an Error.
type Error struct {
	// Op is the operation that failed, e.g. "get_cluster".
	Op  string
	Err error
}

// Error implements the error interface.
func (e *Error) Error() string { return "dcs: " + e.Op + ": " + e.Err.Error() }

// Unwrap exposes the underlying communication failure.
func (e *Error) Unwrap() error { return e.Err }

// Backend is the set of DCS primitives every concrete backend must provide,
// ported from the abstract methods of Patroni's AbstractDCS. All methods must
// be safe for concurrent use; boolean results report whether the operation
// committed (false for lost CAS races and missing keys), while errors report
// that the DCS itself is unreachable.
//
// The backend is constructed with the dcs.Paths of its cluster (see
// NewPaths) and this node's name; backends that do not organize their data
// as a tree simply ignore the paths they do not use.
type Backend interface {
	// SetTTL records the TTL used for keys that expire (leader and member
	// keys); it returns false when the backend rejected the value.
	SetTTL(ttl time.Duration) bool
	// TTL returns the currently configured TTL.
	TTL() time.Duration
	// SetRetryTimeout records how long DCS operations may be retried.
	SetRetryTimeout(d time.Duration)
	// RetryTimeout returns the currently configured retry timeout.
	RetryTimeout() time.Duration

	// LoadCluster reads the cluster state and builds the Cluster object.
	// A cluster that does not exist yields an empty Cluster, not an error.
	LoadCluster(ctx context.Context) (Cluster, error)

	// WriteLeaderOptime writes the legacy optime/leader key holding the
	// last known leader LSN (kept for members older than Patroni 2.1.0).
	WriteLeaderOptime(ctx context.Context, lastLSN int64) bool
	// WriteStatus writes the /status key holding the last known leader LSN
	// and permanent slot state.
	WriteStatus(ctx context.Context, value string) bool
	// WriteFailsafe writes the /failsafe key with the cluster topology.
	WriteFailsafe(ctx context.Context, value string) bool
	// UpdateLeader refreshes the leader key, relying on compare-and-swap so
	// that the lock is kept only by its current owner.
	UpdateLeader(ctx context.Context, leader Leader) bool
	// AttemptToAcquireLeader atomically creates the leader key; it returns
	// false when the key already exists.
	AttemptToAcquireLeader(ctx context.Context) bool

	// SetFailoverValue creates or updates the /failover key; version, when
	// not empty, makes the write conditional on the current key version.
	SetFailoverValue(ctx context.Context, value string, version Version) bool
	// SetConfigValue creates or updates the /config key, with the same
	// conditional-version semantics as SetFailoverValue.
	SetConfigValue(ctx context.Context, value string, version Version) bool
	// SetHistoryValue sets the /history key.
	SetHistoryValue(ctx context.Context, value string) bool
	// SetSyncStateValue sets the /sync key conditionally on version and
	// returns the version of the new key.
	SetSyncStateValue(ctx context.Context, value string, version Version) (Version, bool)
	// DeleteSyncState removes the /sync key conditionally on version.
	DeleteSyncState(ctx context.Context, version Version) bool

	// TouchMember creates or updates this node's member key with the given
	// data, applying the configured TTL.
	TouchMember(ctx context.Context, data map[string]any) bool
	// TakeLeader establishes this node as the leader, overwriting any
	// existing leader key; only used during cluster bootstrap.
	TakeLeader(ctx context.Context) bool
	// Initialize races for cluster initialization: with createNew it creates
	// the initialize key atomically, otherwise it updates the existing key
	// with the PostgreSQL system identifier.
	Initialize(ctx context.Context, createNew bool, sysid string) bool
	// DeleteLeader removes the leader key; it succeeds only when this node
	// owns it (compare-and-swap on the owner name).
	DeleteLeader(ctx context.Context, leader Leader) bool
	// CancelInitialization removes the initialize key.
	CancelInitialization(ctx context.Context) bool
	// DeleteCluster removes all cluster state; used by patronictl only.
	DeleteCluster(ctx context.Context) bool
}

const defaultMemberSlotsTTL = 30 * time.Minute

// ClientConfig configures a Client.
type ClientConfig struct {
	// Name is this node's member name (required).
	Name string
	// Namespace is the DCS namespace; empty means "service".
	Namespace string
	// Scope is the cluster name (required).
	Scope string
	// LoopWait is the HA loop interval.
	LoopWait time.Duration
	// TTL is the expiry time of leader and member keys.
	TTL time.Duration
	// RetryTimeout bounds how long DCS operations may be retried.
	RetryTimeout time.Duration
	// MemberSlotsTTL is the retention time of replication slots of absent
	// members; empty defaults to 30 minutes (Patroni's member_slots_ttl).
	MemberSlotsTTL time.Duration
	// Now returns the current time; defaults to time.Now. Tests replace it
	// with a fake clock.
	Now func() time.Time
}

// Client implements the behaviour Patroni's AbstractDCS shares between all
// DCS backends on top of a Backend: cluster path handling, the cached view of
// the cluster, change detection for the /status and /failsafe keys, the
// leader lock lifecycle and the synchronous replication state.
//
// The zero value is not usable; construct with NewClient.
type Client struct {
	backend Backend
	paths   Paths
	name    string
	now     func() time.Time

	memberSlotsTTL time.Duration

	mu               sync.Mutex
	loopWait         time.Duration
	cluster          *Cluster
	clusterValidTill time.Time
	lastSeen         int64
	lastStatus       map[string]any
	lastRetainSlots  map[string]time.Time
	lastFailsafe     map[string]string
	lastLSN          int64
}

// NewClient wraps a Backend with the generic AbstractDCS behaviour.
func NewClient(b Backend, cfg ClientConfig) *Client {
	c := &Client{
		backend:         b,
		paths:           NewPaths(cfg.Namespace, cfg.Scope, cfg.Name),
		name:            cfg.Name,
		now:             cfg.Now,
		memberSlotsTTL:  cfg.MemberSlotsTTL,
		loopWait:        cfg.LoopWait,
		lastStatus:      map[string]any{"retain_slots": []string{}},
		lastRetainSlots: map[string]time.Time{},
	}
	if c.now == nil {
		c.now = time.Now
	}
	if c.memberSlotsTTL == 0 {
		c.memberSlotsTTL = defaultMemberSlotsTTL
	}
	if cfg.TTL > 0 {
		b.SetTTL(cfg.TTL)
	}
	if cfg.RetryTimeout > 0 {
		b.SetRetryTimeout(cfg.RetryTimeout)
	}
	return c
}

// Name returns this node's member name.
func (c *Client) Name() string { return c.name }

// Paths returns the DCS key names of the cluster.
func (c *Client) Paths() Paths { return c.paths }

// LoopWait returns the HA loop interval.
func (c *Client) LoopWait() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.loopWait
}

// SetLoopWait records a new HA loop interval.
func (c *Client) SetLoopWait(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.loopWait = d
}

// ReloadConfig applies loop_wait, ttl and retry_timeout, mirroring
// AbstractDCS.reload_config.
func (c *Client) ReloadConfig(loopWait, ttl, retryTimeout time.Duration) {
	c.SetLoopWait(loopWait)
	c.backend.SetTTL(ttl)
	c.backend.SetRetryTimeout(retryTimeout)
}

// TTL returns the currently configured leader/member key TTL.
func (c *Client) TTL() time.Duration { return c.backend.TTL() }

// RetryTimeout returns the currently configured DCS retry timeout.
func (c *Client) RetryTimeout() time.Duration { return c.backend.RetryTimeout() }

// LastSeen returns the epoch seconds of the last successful GetCluster.
func (c *Client) LastSeen() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastSeen
}

// GetCluster retrieves a fresh view of the cluster, updates the cached
// cluster and the /status and /failsafe bookkeeping used for change
// detection, and refreshes LastSeen. On a backend failure the cache is
// reset and the error is returned, wrapped in an *Error.
func (c *Client) GetCluster(ctx context.Context) (*Cluster, error) {
	cluster, err := c.backend.LoadCluster(ctx)
	if err != nil {
		c.ResetCluster()
		var dcsErr *Error
		if errors.As(err, &dcsErr) {
			return nil, err
		}
		return nil, &Error{Op: "get_cluster", Err: err}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.cluster = &cluster
	c.clusterValidTill = c.now().Add(c.backend.TTL())
	c.lastSeen = c.now().Unix()
	retainSlots := cluster.Status.RetainSlots
	if retainSlots == nil {
		retainSlots = []string{}
	}
	c.lastStatus = map[string]any{"optime": cluster.Status.LastLSN, "retain_slots": retainSlots}
	if len(cluster.Status.Slots) > 0 {
		slots := make(map[string]any, len(cluster.Status.Slots))
		for k, v := range cluster.Status.Slots {
			slots[k] = v
		}
		c.lastStatus["slots"] = slots
	}
	c.lastFailsafe = cluster.Failsafe
	return &cluster, nil
}

// Cluster returns the cached cluster view while it is still valid (loaded
// less than a TTL ago), or nil. It mirrors the AbstractDCS.cluster property.
func (c *Client) Cluster() *Cluster {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cluster != nil && c.clusterValidTill.After(c.now()) {
		return c.cluster
	}
	return nil
}

// ResetCluster drops the cached cluster view.
func (c *Client) ResetCluster() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cluster = nil
	c.clusterValidTill = time.Time{}
}

// WriteLeaderOptime writes the last known leader LSN to the /status key,
// mirroring AbstractDCS.write_leader_optime.
func (c *Client) WriteLeaderOptime(ctx context.Context, lastLSN int64) {
	c.WriteStatus(ctx, map[string]any{"optime": lastLSN})
}

// WriteStatus writes the /status key when its content changed, mirroring
// AbstractDCS.write_status: slots and retain_slots missing from value are
// carried over from the last known status, nil values are dropped, and the
// write is skipped when nothing changed. When the cluster still has members
// older than Patroni 2.1.0, the legacy optime/leader key is written too.
func (c *Client) WriteStatus(ctx context.Context, value map[string]any) {
	merged := make(map[string]any, len(value)+2)
	for k, v := range value {
		merged[k] = v
	}

	c.mu.Lock()
	for _, name := range []string{"slots", "retain_slots"} {
		if _, ok := merged[name]; !ok {
			if v, ok := c.lastStatus[name]; ok && truthy(v) {
				merged[name] = v
			}
		}
	}
	for k, v := range merged {
		if isNilValue(v) {
			delete(merged, k)
		}
	}
	if !canonicalEqual(c.lastStatus, merged) {
		if data, ok := canonicalJSON(merged); ok && c.backend.WriteStatus(ctx, data) {
			c.lastStatus = merged
		}
	}

	// Members older than 2.1.0 don't understand /status and read the legacy
	// optime/leader key instead.
	cluster := c.cluster
	var minVersion []int
	if cluster != nil && c.clusterValidTill.After(c.now()) {
		minVersion = cluster.MinVersion()
	}
	if opt, ok := pyInt(merged["optime"]); ok && minVersion != nil &&
		CompareVersions(minVersion, []int{2, 1, 0}) < 0 && c.lastLSN != opt {
		c.lastLSN = opt
		c.backend.WriteLeaderOptime(ctx, opt)
	}
	c.mu.Unlock()
}

// WriteFailsafe writes the /failsafe key when the topology changed,
// mirroring AbstractDCS.write_failsafe.
func (c *Client) WriteFailsafe(ctx context.Context, value map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if canonicalEqual(c.lastFailsafe, value) {
		return
	}
	if data, ok := canonicalJSON(value); ok && c.backend.WriteFailsafe(ctx, data) {
		c.lastFailsafe = value
	}
}

// Failsafe returns the last failsafe topology written or loaded.
func (c *Client) Failsafe() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastFailsafe
}

// UpdateLeader refreshes the leader key and, when that succeeded, writes the
// /status key (with the retain-slots bookkeeping) and optionally the
// /failsafe topology, mirroring AbstractDCS.update_leader. lastLSN nil or
// zero skips the status write; failsafe nil skips the failsafe write.
func (c *Client) UpdateLeader(ctx context.Context, cluster *Cluster, lastLSN *int64,
	slots map[string]int64, failsafe map[string]string) bool {
	if cluster == nil || cluster.Leader == nil {
		return false
	}
	ret := c.backend.UpdateLeader(ctx, *cluster.Leader)
	if ret && lastLSN != nil && *lastLSN != 0 {
		// Like upstream, retain_slots is always present (nil when empty),
		// so write_status does not carry the previous value over.
		status := map[string]any{"optime": *lastLSN, "retain_slots": c.buildRetainSlots(cluster, slots)}
		if len(slots) > 0 {
			m := make(map[string]any, len(slots))
			for k, v := range slots {
				m[k] = v
			}
			status["slots"] = m
		}
		c.WriteStatus(ctx, status)
	}
	if ret && failsafe != nil {
		c.WriteFailsafe(ctx, failsafe)
	}
	return ret
}

// buildRetainSlots maintains the retention policy of physical member slots:
// slots of cluster members observed on the leader are kept for
// MemberSlotsTTL after the member disappears, mirroring
// AbstractDCS._build_retain_slots. Like upstream, found_self is evaluated
// against the last member of the list, so a node whose key is not the last
// one published keeps its slot even when tagged nostream.
func (c *Client) buildRetainSlots(cluster *Cluster, slots map[string]int64) []string {
	timestamp := c.now()
	if len(slots) > 0 {
		members := map[string]bool{}
		foundSelf := false
		for _, member := range cluster.Members {
			foundSelf = member.Name == c.name
			if !member.Tags().Nostream() {
				members[SlotNameFromMemberName(member.Name)] = true
			}
		}
		if !foundSelf {
			// Our own member key may be missing from the DCS; keep the
			// slot so WAL is still available when we come back.
			members[SlotNameFromMemberName(c.name)] = true
		}
		permanent := cluster.PermanentPhysicalSlots()
		c.mu.Lock()
		for name := range slots {
			if members[name] && !hasKey(permanent, name) {
				c.lastRetainSlots[name] = timestamp
			}
		}
		c.mu.Unlock()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for name, ts := range c.lastRetainSlots {
		if !ts.Add(c.memberSlotsTTL).After(timestamp) {
			delete(c.lastRetainSlots, name)
		}
	}
	names := make([]string, 0, len(c.lastRetainSlots))
	for name := range c.lastRetainSlots {
		names = append(names, name)
	}
	slices.Sort(names)
	if len(names) == 0 {
		return nil
	}
	return names
}

// AcquireLeaderLock races for the leader key and, on success, resets the
// retention time of the slots recorded in the /status key — a promoted node
// starts a fresh retention window. It mirrors
// AbstractDCS.acquire_leader_lock.
func (c *Client) AcquireLeaderLock(ctx context.Context) bool {
	ret := c.backend.AttemptToAcquireLeader(ctx)
	if ret {
		timestamp := c.now()
		c.mu.Lock()
		c.lastRetainSlots = map[string]time.Time{}
		switch names := c.lastStatus["retain_slots"].(type) {
		case []string:
			for _, n := range names {
				c.lastRetainSlots[n] = timestamp
			}
		case []any:
			for _, n := range names {
				if s, ok := n.(string); ok {
					c.lastRetainSlots[s] = timestamp
				}
			}
		}
		c.mu.Unlock()
	}
	return ret
}

// ManualFailover writes the /failover key from its parts, mirroring
// AbstractDCS.manual_failover.
func (c *Client) ManualFailover(ctx context.Context, leader, candidate string,
	scheduledAt *time.Time, version Version) bool {
	value := map[string]any{}
	if leader != "" {
		value["leader"] = leader
	}
	if candidate != "" {
		value["member"] = candidate
	}
	if scheduledAt != nil {
		value["scheduled_at"] = pyISOFormat(*scheduledAt)
	}
	data, err := json.Marshal(value)
	if err != nil {
		return false
	}
	return c.backend.SetFailoverValue(ctx, string(data), version)
}

// DeleteLeader writes the last known LSN to /status and then removes the
// leader key, mirroring AbstractDCS.delete_leader; with a nil leader it only
// writes the status.
func (c *Client) DeleteLeader(ctx context.Context, leader *Leader, lastLSN *int64) bool {
	if lastLSN != nil && *lastLSN != 0 {
		c.WriteStatus(ctx, map[string]any{"optime": *lastLSN})
	}
	if leader == nil {
		return false
	}
	return c.backend.DeleteLeader(ctx, *leader)
}

// SyncStateValue builds the /sync key value, mirroring the AbstractDCS
// sync_state static method: the standby list is sorted and comma-joined, and
// empty values are rendered as JSON null.
func SyncStateValue(leader string, syncStandby []string, quorum *int) map[string]any {
	sorted := slices.Clone(syncStandby)
	slices.Sort(sorted)
	var standby any
	if len(sorted) > 0 {
		standby = strings.Join(sorted, ",")
	}
	var q any
	if quorum != nil {
		q = *quorum
	}
	return map[string]any{"leader": leader, "quorum": q, "sync_standby": standby}
}

// WriteSyncState writes the /sync key built by SyncStateValue and returns
// the new sync state with the version assigned by the backend, mirroring
// AbstractDCS.write_sync_state.
func (c *Client) WriteSyncState(ctx context.Context, leader string, syncStandby []string,
	quorum *int, version Version) (*SyncState, bool) {
	value := SyncStateValue(leader, syncStandby, quorum)
	data, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	v, ok := c.backend.SetSyncStateValue(ctx, string(data), version)
	if !ok {
		return nil, false
	}
	syncState := ParseSyncState(v, value)
	return &syncState, true
}

// SetFailoverValue creates or updates the /failover key; see Backend.
func (c *Client) SetFailoverValue(ctx context.Context, value string, version Version) bool {
	return c.backend.SetFailoverValue(ctx, value, version)
}

// SetConfigValue creates or updates the /config key; see Backend.
func (c *Client) SetConfigValue(ctx context.Context, value string, version Version) bool {
	return c.backend.SetConfigValue(ctx, value, version)
}

// SetHistoryValue sets the /history key; see Backend.
func (c *Client) SetHistoryValue(ctx context.Context, value string) bool {
	return c.backend.SetHistoryValue(ctx, value)
}

// SetSyncStateValue sets the /sync key; see Backend.
func (c *Client) SetSyncStateValue(ctx context.Context, value string, version Version) (Version, bool) {
	return c.backend.SetSyncStateValue(ctx, value, version)
}

// DeleteSyncState removes the /sync key; see Backend.
func (c *Client) DeleteSyncState(ctx context.Context, version Version) bool {
	return c.backend.DeleteSyncState(ctx, version)
}

// TouchMember publishes this node's member data; see Backend.
func (c *Client) TouchMember(ctx context.Context, data map[string]any) bool {
	return c.backend.TouchMember(ctx, data)
}

// TakeLeader establishes this node as the leader, overwriting the leader
// key; only used during cluster bootstrap. See Backend.
func (c *Client) TakeLeader(ctx context.Context) bool {
	return c.backend.TakeLeader(ctx)
}

// Initialize races for cluster initialization; see Backend.
func (c *Client) Initialize(ctx context.Context, createNew bool, sysid string) bool {
	return c.backend.Initialize(ctx, createNew, sysid)
}

// CancelInitialization removes the initialize key; see Backend.
func (c *Client) CancelInitialization(ctx context.Context) bool {
	return c.backend.CancelInitialization(ctx)
}

// DeleteCluster removes all cluster state; used by patronictl only. See
// Backend.
func (c *Client) DeleteCluster(ctx context.Context) bool {
	return c.backend.DeleteCluster(ctx)
}

// canonicalJSON renders v the way it would be stored in the DCS: JSON object
// keys are sorted, numbers are rendered without a fractional part when
// integral. It reports false when v cannot be marshalled.
func canonicalJSON(v any) (string, bool) {
	b, err := json.Marshal(v)
	return string(b), err == nil
}

// canonicalEqual compares two values by their canonical JSON rendering,
// which mirrors Patroni's deep_compare for the JSON-derived data stored in
// the DCS (int64(1) and float64(1) both render as "1").
func canonicalEqual(a, b any) bool {
	aj, aok := canonicalJSON(a)
	if !aok {
		return false
	}
	bj, bok := canonicalJSON(b)
	return bok && aj == bj
}

func hasKey(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

// isNilValue reports whether v is nil, including typed nils (a nil slice or
// map stored in an any is not comparable to nil directly).
func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	switch t := v.(type) {
	case []string:
		return t == nil
	case []any:
		return t == nil
	case map[string]any:
		return t == nil
	}
	return false
}

// pyISOFormat renders t the way Python's datetime.isoformat() does:
// microseconds are rendered with exactly six digits when non-zero, and the
// UTC offset as +HH:MM (always present: Go has no naive times, so a UTC time
// renders as +00:00 the way a tz-aware Python datetime does).
func pyISOFormat(t time.Time) string {
	var b strings.Builder
	b.WriteString(t.Format("2006-01-02T15:04:05"))
	if micro := t.Nanosecond() / 1000; micro != 0 {
		fmt.Fprintf(&b, ".%06d", micro)
	}
	_, offset := t.Zone()
	if offset == 0 {
		b.WriteString("+00:00")
		return b.String()
	}
	sign := "+"
	if offset < 0 {
		sign = "-"
		offset = -offset
	}
	fmt.Fprintf(&b, "%s%02d:%02d", sign, offset/3600, offset%3600/60)
	return b.String()
}
