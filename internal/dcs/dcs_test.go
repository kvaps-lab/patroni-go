package dcs_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kvaps-lab/patroni-go/internal/dcs"
	"github.com/kvaps-lab/patroni-go/internal/dcs/mem"
)

// The expectations in this file pin the observable behaviour of Patroni's
// AbstractDCS generic layer (patroni/dcs/__init__.py) running on top of a
// fake etcd-like backend: cluster caching, /status and /failsafe change
// detection, the leader lock lifecycle and the synchronous replication state.

// bed is a test harness: one simulated DCS (state) with a fake clock, from
// which any number of cluster nodes (client + store pairs) can be made.
type bed struct {
	t     *testing.T
	now   time.Time
	state *mem.State
}

func newBed(t *testing.T) *bed {
	t.Helper()
	return &bed{
		t:     t,
		now:   time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC),
		state: mem.NewState(),
	}
}

func (b *bed) advance(d time.Duration) { b.now = b.now.Add(d) }

func (b *bed) paths(name string) dcs.Paths {
	return dcs.NewPaths("service", "beta", name)
}

// node returns a Client for name together with its Store for assertions.
func (b *bed) node(name string, ttl time.Duration) (*dcs.Client, *mem.Store) {
	paths := b.paths(name)
	store := mem.New(b.state, name, paths)
	store.Now = func() time.Time { return b.now }
	client := dcs.NewClient(store, dcs.ClientConfig{
		Name:           name,
		Namespace:      "service",
		Scope:          "beta",
		TTL:            ttl,
		MemberSlotsTTL: 30 * time.Minute,
		Now:            func() time.Time { return b.now },
	})
	return client, store
}

func TestPaths(t *testing.T) {
	t.Parallel()
	got := dcs.NewPaths("service", "beta", "node1")
	want := dcs.Paths{
		Base:         "/service/beta",
		Initialize:   "/service/beta/initialize",
		Config:       "/service/beta/config",
		Members:      "/service/beta/members",
		Member:       "/service/beta/members/node1",
		Leader:       "/service/beta/leader",
		Failover:     "/service/beta/failover",
		History:      "/service/beta/history",
		Status:       "/service/beta/status",
		LeaderOptime: "/service/beta/optime/leader",
		Sync:         "/service/beta/sync",
		Failsafe:     "/service/beta/failsafe",
	}
	if got != want {
		t.Errorf("NewPaths = %+v, want %+v", got, want)
	}
	if got := dcs.NewPaths("", "scope", "n").Base; got != "/service/scope" {
		t.Errorf("empty namespace Base = %q, want \"/service/scope\"", got)
	}
	if got := dcs.NewPaths("ns//x", "scope", "n").Base; got != "/ns/x/scope" {
		t.Errorf("slashes not collapsed: %q", got)
	}
}

func TestGetClusterEmpty(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, _ := b.node("node1", 30*time.Second)

	cluster, err := c.GetCluster(context.Background())
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if !cluster.IsEmpty() {
		t.Errorf("GetCluster on an empty DCS = %+v, want an empty cluster", cluster)
	}
	if c.LastSeen() != b.now.Unix() {
		t.Errorf("LastSeen() = %d, want %d", c.LastSeen(), b.now.Unix())
	}
}

func TestGetClusterCaching(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, _ := b.node("node1", 30*time.Second)
	ctx := context.Background()

	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if c.Cluster() == nil {
		t.Fatal("Cluster() = nil right after GetCluster")
	}
	b.advance(29 * time.Second)
	if c.Cluster() == nil {
		t.Error("Cluster() = nil before the TTL elapsed")
	}
	b.advance(2 * time.Second)
	if c.Cluster() != nil {
		t.Error("Cluster() != nil after the TTL elapsed")
	}
}

func TestGetClusterError(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()

	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	injected := errors.New("connection refused")
	store.Err = injected
	_, err := c.GetCluster(ctx)
	if err == nil {
		t.Fatal("GetCluster with an unreachable DCS: want an error")
	}
	var dcsErr *dcs.Error
	if !errors.As(err, &dcsErr) {
		t.Fatalf("GetCluster error = %T %v, want a *dcs.Error", err, err)
	}
	if !errors.Is(err, injected) {
		t.Errorf("GetCluster error = %v, want it to wrap the injected one", err)
	}
	if c.Cluster() != nil {
		t.Error("Cluster() != nil after a failed GetCluster, want the cache reset")
	}
}

func TestWriteStatusSkipsUnchanged(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	// Seed the status key and load it, so the client knows the last state.
	if !store.WriteStatus(ctx, `{"optime":5,"retain_slots":["a"]}`) {
		t.Fatal("WriteStatus seed = false")
	}
	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}

	_, verBefore, _ := store.Value(paths.Status)
	c.WriteStatus(ctx, map[string]any{"optime": int64(5)})
	_, verAfter, _ := store.Value(paths.Status)
	if verBefore != verAfter {
		t.Error("unchanged status was written again")
	}

	// The retain_slots value is carried over from the last known status.
	c.WriteStatus(ctx, map[string]any{"optime": int64(6)})
	value, _, ok := store.Value(paths.Status)
	if !ok || value != `{"optime":6,"retain_slots":["a"]}` {
		t.Errorf("status key = %q, want %q", value, `{"optime":6,"retain_slots":["a"]}`)
	}
}

func TestWriteStatusCopiesSlots(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	if !store.WriteStatus(ctx, `{"optime":5,"slots":{"s1":9},"retain_slots":["a"]}`) {
		t.Fatal("WriteStatus seed = false")
	}
	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}

	c.WriteStatus(ctx, map[string]any{"optime": int64(6)})
	value, _, _ := store.Value(paths.Status)
	if want := `{"optime":6,"retain_slots":["a"],"slots":{"s1":9}}`; value != want {
		t.Errorf("status key = %q, want %q", value, want)
	}

	// A nil value is dropped instead of being carried over: the key is
	// present, so the copy step does not apply.
	c.WriteStatus(ctx, map[string]any{"optime": int64(7), "slots": nil})
	value, _, _ = store.Value(paths.Status)
	if want := `{"optime":7,"retain_slots":["a"]}`; value != want {
		t.Errorf("status key = %q, want %q", value, want)
	}
}

func TestWriteStatusLegacyOptime(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// With a member older than 2.1.0 the legacy optime/leader key is
	// written in addition to /status, and only when the LSN changes.
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	paths := b.paths("node1")
	if !store.TouchMember(ctx, map[string]any{"version": "1.6.5"}) {
		t.Fatal("TouchMember = false")
	}
	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	c.WriteStatus(ctx, map[string]any{"optime": int64(42)})
	if value, _, ok := store.Value(paths.LeaderOptime); !ok || value != "42" {
		t.Errorf("optime/leader = %q (present %v), want \"42\"", value, ok)
	}
	_, verBefore, _ := store.Value(paths.LeaderOptime)
	c.WriteStatus(ctx, map[string]any{"optime": int64(42)})
	_, verAfter, _ := store.Value(paths.LeaderOptime)
	if verBefore != verAfter {
		t.Error("optime/leader rewritten although the LSN did not change")
	}

	// With only 2.1.0+ members the legacy key is not written.
	b = newBed(t)
	c, store = b.node("node1", 30*time.Second)
	if !store.TouchMember(ctx, map[string]any{"version": "2.1.0"}) {
		t.Fatal("TouchMember = false")
	}
	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	c.WriteStatus(ctx, map[string]any{"optime": int64(42)})
	if _, _, ok := store.Value(paths.LeaderOptime); ok {
		t.Error("optime/leader written although no member needs it")
	}
}

func TestWriteLeaderOptime(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()

	// A 2.1.0+ member avoids the legacy key; WriteLeaderOptime goes through
	// the /status change detection like upstream.
	if !store.TouchMember(ctx, map[string]any{"version": "2.1.0"}) {
		t.Fatal("TouchMember = false")
	}
	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	c.WriteLeaderOptime(ctx, 11)
	value, _, ok := store.Value(b.paths("node1").Status)
	if !ok || value != `{"optime":11}` {
		t.Errorf("status key = %q, want %q", value, `{"optime":11}`)
	}
}

func TestUpdateLeader(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c1, store := b.node("node1", 30*time.Second)
	c2, _ := b.node("node2", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	if !c1.TakeLeader(ctx) {
		t.Fatal("TakeLeader = false")
	}
	cluster, err := c1.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if cluster.Leader == nil || cluster.Leader.Name() != "node1" {
		t.Fatalf("cluster leader = %+v, want node1", cluster.Leader)
	}

	lsn := int64(100)
	slots := map[string]int64{"s1": 9}
	failsafe := map[string]string{"node1": "http://1", "node2": "http://2"}
	if !c1.UpdateLeader(ctx, cluster, &lsn, slots, failsafe) {
		t.Fatal("UpdateLeader = false")
	}
	if value, _, ok := store.Value(paths.Status); !ok || value != `{"optime":100,"slots":{"s1":9}}` {
		t.Errorf("status key = %q, want %q", value, `{"optime":100,"slots":{"s1":9}}`)
	}
	if value, _, ok := store.Value(paths.Failsafe); !ok || value != `{"node1":"http://1","node2":"http://2"}` {
		t.Errorf("failsafe key = %q", value)
	}

	// A second update with the same values writes nothing.
	_, statusVer, _ := store.Value(paths.Status)
	_, failsafeVer, _ := store.Value(paths.Failsafe)
	if !c1.UpdateLeader(ctx, cluster, &lsn, slots, failsafe) {
		t.Fatal("UpdateLeader = false on refresh")
	}
	if _, v, _ := store.Value(paths.Status); v != statusVer {
		t.Error("status key rewritten although nothing changed")
	}
	if _, v, _ := store.Value(paths.Failsafe); v != failsafeVer {
		t.Error("failsafe key rewritten although nothing changed")
	}

	// Another node cannot refresh the lock.
	cluster2, err := c2.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if c2.UpdateLeader(ctx, cluster2, &lsn, nil, nil) {
		t.Error("UpdateLeader by the non-owner = true, want false")
	}
}

func TestUpdateLeaderRetainSlots(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// members/ holds anode (this node, tagged nostream) and zother; the
	// slot names follow the member names.
	b := newBed(t)
	c, store := b.node("anode", 30*time.Second)
	other, _ := b.node("zother", 30*time.Second)
	if !store.SetConfigValue(ctx, `{"permanent_replication_slots":{"perm":null,"phys":{"type":"physical"},"log":{"type":"logical","database":"db","plugin":"pgoutput"}}}`, "") {
		t.Fatal("SetConfigValue = false")
	}
	if !c.TouchMember(ctx, map[string]any{"tags": map[string]any{"nostream": true}}) {
		t.Fatal("TouchMember = false")
	}
	if !other.TouchMember(ctx, map[string]any{"state": "running"}) {
		t.Fatal("TouchMember = false")
	}
	if !c.TakeLeader(ctx) {
		t.Fatal("TakeLeader = false")
	}
	cluster, err := c.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}

	// Upstream evaluates found_self against the LAST member of the list, so
	// anode keeps its slot even though it is tagged nostream: zother is the
	// last member and its name does not match.
	lsn := int64(1)
	slots := map[string]int64{"anode": 5, "zother": 7, "perm": 9, "phys": 3, "log": 1}
	if !c.UpdateLeader(ctx, cluster, &lsn, slots, nil) {
		t.Fatal("UpdateLeader = false")
	}
	value, _, _ := store.Value(b.paths("anode").Status)
	if want := `{"optime":1,"retain_slots":["anode","zother"],"slots":{"anode":5,"log":1,"perm":9,"phys":3,"zother":7}}`; value != want {
		t.Errorf("status key = %q, want %q", value, want)
	}

	// When this node is the last member, its nostream tag is honored and
	// its slot is excluded.
	b = newBed(t)
	c, store = b.node("znode", 30*time.Second)
	other, _ = b.node("anode", 30*time.Second)
	if !store.SetConfigValue(ctx, `{"permanent_replication_slots":{"perm":null}}`, "") {
		t.Fatal("SetConfigValue = false")
	}
	if !c.TouchMember(ctx, map[string]any{"tags": map[string]any{"nostream": true}}) {
		t.Fatal("TouchMember = false")
	}
	if !other.TouchMember(ctx, map[string]any{}) {
		t.Fatal("TouchMember = false")
	}
	if !c.TakeLeader(ctx) {
		t.Fatal("TakeLeader = false")
	}
	cluster, err = c.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if !c.UpdateLeader(ctx, cluster, &lsn, map[string]int64{"anode": 5, "znode": 7}, nil) {
		t.Fatal("UpdateLeader = false")
	}
	value, _, _ = store.Value(b.paths("znode").Status)
	if want := `{"optime":1,"retain_slots":["anode"],"slots":{"anode":5,"znode":7}}`; value != want {
		t.Errorf("status key = %q, want %q", value, want)
	}
}

func TestUpdateLeaderRetainSlotsExpiry(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	if !c.TouchMember(ctx, map[string]any{"state": "running"}) {
		t.Fatal("TouchMember = false")
	}
	if !c.TakeLeader(ctx) {
		t.Fatal("TakeLeader = false")
	}
	cluster, err := c.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}

	// Observing the member's slot starts a retention window.
	lsn := int64(100)
	if !c.UpdateLeader(ctx, cluster, &lsn, map[string]int64{"node1": 5}, nil) {
		t.Fatal("UpdateLeader = false")
	}
	if value, _, _ := store.Value(paths.Status); value != `{"optime":100,"retain_slots":["node1"],"slots":{"node1":5}}` {
		t.Fatalf("status key = %q", value)
	}

	// After the member_slots_ttl the slot is not retained anymore. The
	// leader key expired in the meantime, so the owner re-acquires it.
	b.advance(31 * time.Minute)
	lsn = 101
	if !c.UpdateLeader(ctx, cluster, &lsn, nil, nil) {
		t.Fatal("UpdateLeader = false")
	}
	if value, _, _ := store.Value(paths.Status); value != `{"optime":101,"slots":{"node1":5}}` {
		t.Errorf("status key = %q, want the expired retain_slots gone", value)
	}
}

func TestAcquireLeaderLock(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c1, store := b.node("node1", 30*time.Second)
	c2, _ := b.node("node2", 30*time.Second)
	ctx := context.Background()

	if !c1.AcquireLeaderLock(ctx) {
		t.Fatal("first AcquireLeaderLock = false")
	}
	if c2.AcquireLeaderLock(ctx) {
		t.Error("second AcquireLeaderLock = true, want false (the race is lost)")
	}
	if value, _, ok := store.Value(b.paths("node1").Leader); !ok || value != "node1" {
		t.Errorf("leader key = %q (present %v), want node1", value, ok)
	}
}

func TestAcquireLeaderLockResetsRetention(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	// The status key retains node1's slot; loading it seeds the client's
	// bookkeeping.
	if !store.WriteStatus(ctx, `{"optime":50,"retain_slots":["node1"]}`) {
		t.Fatal("WriteStatus seed = false")
	}
	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}

	// A promotion resets the retention time of the recorded slots, so they
	// survive even when the member_slots_ttl has already elapsed.
	b.advance(31 * time.Minute)
	if !c.AcquireLeaderLock(ctx) {
		t.Fatal("AcquireLeaderLock = false")
	}
	cluster, err := c.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	lsn := int64(60)
	if !c.UpdateLeader(ctx, cluster, &lsn, nil, nil) {
		t.Fatal("UpdateLeader = false")
	}
	if value, _, _ := store.Value(paths.Status); value != `{"optime":60,"retain_slots":["node1"]}` {
		t.Errorf("status key = %q, want the retention window reset", value)
	}
}

func TestManualFailover(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	at := time.Date(2020, 1, 14, 10, 9, 57, 139400000, time.UTC)
	if !c.ManualFailover(ctx, "leader1", "node2", &at, "") {
		t.Fatal("ManualFailover = false")
	}
	if value, _, ok := store.Value(paths.Failover); !ok ||
		value != `{"leader":"leader1","member":"node2","scheduled_at":"2020-01-14T10:09:57.139400+00:00"}` {
		t.Errorf("failover key = %q", value)
	}

	if !c.ManualFailover(ctx, "", "", nil, "") {
		t.Fatal("ManualFailover(clear) = false")
	}
	if value, _, _ := store.Value(paths.Failover); value != `{}` {
		t.Errorf("cleared failover key = %q, want {}", value)
	}

	// The write is conditional on the version read from the cluster.
	if !store.SetFailoverValue(ctx, `{"leader":"a"}`, "") {
		t.Fatal("SetFailoverValue seed = false")
	}
	cluster, err := c.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if c.ManualFailover(ctx, "x", "", nil, "999999") {
		t.Error("ManualFailover with a stale version = true, want false")
	}
	if !c.ManualFailover(ctx, "x", "", nil, cluster.Failover.Version) {
		t.Error("ManualFailover with the current version = false, want true")
	}
}

func TestDeleteLeader(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c1, store := b.node("node1", 30*time.Second)
	c2, _ := b.node("node2", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	if !c1.TakeLeader(ctx) {
		t.Fatal("TakeLeader = false")
	}

	// A non-owner cannot delete the leader key.
	cluster2, err := c2.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if c2.DeleteLeader(ctx, cluster2.Leader, nil) {
		t.Error("DeleteLeader by the non-owner = true, want false")
	}
	if _, _, ok := store.Value(paths.Leader); !ok {
		t.Fatal("leader key deleted by the non-owner")
	}

	// The owner deletes it, after writing the last known LSN to /status.
	cluster1, err := c1.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	lsn := int64(9)
	if !c1.DeleteLeader(ctx, cluster1.Leader, &lsn) {
		t.Fatal("DeleteLeader by the owner = false")
	}
	if _, _, ok := store.Value(paths.Leader); ok {
		t.Error("leader key still present after DeleteLeader")
	}
	if value, _, _ := store.Value(paths.Status); value != `{"optime":9}` {
		t.Errorf("status key = %q, want %q", value, `{"optime":9}`)
	}

	if c1.DeleteLeader(ctx, nil, nil) {
		t.Error("DeleteLeader(nil) = true, want false")
	}
}

func TestWriteSyncState(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	quorum := 1
	sync, ok := c.WriteSyncState(ctx, "leader1", []string{"b", "a"}, &quorum, "")
	if !ok || sync == nil {
		t.Fatalf("WriteSyncState = %+v, %v", sync, ok)
	}
	if value, _, _ := store.Value(paths.Sync); value != `{"leader":"leader1","quorum":1,"sync_standby":"a,b"}` {
		t.Errorf("sync key = %q", value)
	}
	if sync.Leader != "leader1" || sync.SyncStandby != "a,b" || sync.Quorum != 1 || sync.Version == "" {
		t.Errorf("returned SyncState = %+v", sync)
	}

	// An empty standby list and no quorum render as JSON null.
	sync, ok = c.WriteSyncState(ctx, "leader1", nil, nil, "")
	if !ok || sync == nil {
		t.Fatalf("WriteSyncState = %+v, %v", sync, ok)
	}
	if value, _, _ := store.Value(paths.Sync); value != `{"leader":"leader1","quorum":null,"sync_standby":null}` {
		t.Errorf("sync key = %q", value)
	}
	if sync.Quorum != 0 {
		t.Errorf("Quorum = %d, want 0", sync.Quorum)
	}

	if sync, ok := c.WriteSyncState(ctx, "x", nil, nil, "999999"); ok || sync != nil {
		t.Errorf("WriteSyncState with a stale version = %+v, %v, want nil, false", sync, ok)
	}
}

func TestWriteFailsafe(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	c.WriteFailsafe(ctx, map[string]string{"node2": "http://2"})
	if value, _, ok := store.Value(paths.Failsafe); !ok || value != `{"node2":"http://2"}` {
		t.Errorf("failsafe key = %q", value)
	}

	// Writing the same topology again is a no-op.
	_, verBefore, _ := store.Value(paths.Failsafe)
	c.WriteFailsafe(ctx, map[string]string{"node2": "http://2"})
	if _, verAfter, _ := store.Value(paths.Failsafe); verBefore != verAfter {
		t.Error("failsafe key rewritten although the topology did not change")
	}

	c.WriteFailsafe(ctx, map[string]string{"node2": "http://x"})
	if got := c.Failsafe(); got["node2"] != "http://x" {
		t.Errorf("Failsafe() = %v", got)
	}
}

func TestGetClusterSeedsChangeDetection(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)
	ctx := context.Background()
	paths := b.paths("node1")

	// Loading the cluster seeds the change detection: writing the values
	// just loaded is a no-op. This is what keeps the REST API from
	// hammering the DCS.
	if !store.WriteFailsafe(ctx, `{"node1":"http://1"}`) {
		t.Fatal("WriteFailsafe seed = false")
	}
	if !store.WriteStatus(ctx, `{"optime":7,"retain_slots":["a"]}`) {
		t.Fatal("WriteStatus seed = false")
	}
	if _, err := c.GetCluster(ctx); err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	_, failsafeVer, _ := store.Value(paths.Failsafe)
	_, statusVer, _ := store.Value(paths.Status)
	c.WriteFailsafe(ctx, map[string]string{"node1": "http://1"})
	c.WriteStatus(ctx, map[string]any{"optime": int64(7)})
	if _, v, _ := store.Value(paths.Failsafe); v != failsafeVer {
		t.Error("failsafe rewritten although it was just loaded")
	}
	if _, v, _ := store.Value(paths.Status); v != statusVer {
		t.Error("status rewritten although it was just loaded")
	}
}

func TestClientInitializeAndDeleteCluster(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, _ := b.node("node1", 30*time.Second)
	ctx := context.Background()

	if !c.Initialize(ctx, true, "") {
		t.Fatal("Initialize(create) = false")
	}
	if c.Initialize(ctx, true, "") {
		t.Error("second Initialize(create) = true, want false")
	}
	if !c.Initialize(ctx, false, "sysid") {
		t.Error("Initialize(update) = false")
	}
	cluster, err := c.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if cluster.Initialize == nil || *cluster.Initialize != "sysid" {
		t.Errorf("Initialize = %v, want \"sysid\"", cluster.Initialize)
	}

	if !c.TakeLeader(ctx) || !c.TouchMember(ctx, map[string]any{}) || !c.SetHistoryValue(ctx, "[]") {
		t.Fatal("seed failed")
	}
	if !c.DeleteCluster(ctx) {
		t.Error("DeleteCluster = false")
	}
	cluster, err = c.GetCluster(ctx)
	if err != nil {
		t.Fatalf("GetCluster: %v", err)
	}
	if !cluster.IsEmpty() {
		t.Errorf("cluster after DeleteCluster = %+v, want empty", cluster)
	}
	if c.DeleteCluster(ctx) {
		t.Error("DeleteCluster of an empty cluster = true, want false")
	}
}

func TestReloadConfig(t *testing.T) {
	t.Parallel()
	b := newBed(t)
	c, store := b.node("node1", 30*time.Second)

	if c.LoopWait() != 0 {
		t.Errorf("LoopWait() = %v, want 0 before ReloadConfig", c.LoopWait())
	}
	c.ReloadConfig(5*time.Second, 60*time.Second, 10*time.Second)
	if c.LoopWait() != 5*time.Second || c.TTL() != 60*time.Second || c.RetryTimeout() != 10*time.Second {
		t.Errorf("ReloadConfig: loopWait=%v ttl=%v retryTimeout=%v",
			c.LoopWait(), c.TTL(), c.RetryTimeout())
	}
	if store.TTL() != 60*time.Second {
		t.Errorf("store TTL = %v, want 60s", store.TTL())
	}
}
