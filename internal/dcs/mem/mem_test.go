package mem

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kvaps-lab/patroni-go/internal/dcs"
)

// The expectations in this file pin the CAS and TTL semantics of an
// etcd-like DCS backend that the higher-level dcs.Client tests build on.

func testStores(t *testing.T) (*State, *Store, *Store, func(time.Duration)) {
	t.Helper()
	state := NewState()
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	s1 := New(state, "node1", dcs.NewPaths("service", "beta", "node1"))
	s2 := New(state, "node2", dcs.NewPaths("service", "beta", "node2"))
	s1.Now, s2.Now = clock, clock
	s1.SetTTL(30 * time.Second)
	s2.SetTTL(30 * time.Second)
	advance := func(d time.Duration) { now = now.Add(d) }
	return state, s1, s2, advance
}

func TestStoreLeaderCAS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, s2, _ := testStores(t)

	// Only one node wins the leader race.
	first, second := s1.AttemptToAcquireLeader(ctx), s2.AttemptToAcquireLeader(ctx)
	if first == second {
		t.Fatalf("both nodes got the same race result: %v", first)
	}
	value, _, ok := s1.Value(dcs.NewPaths("service", "beta", "node1").Leader)
	if !ok || value != "node1" {
		t.Errorf("leader key = %q, want the winner name node1", value)
	}

	// The owner refreshes the lock; the other node cannot.
	if !s1.UpdateLeader(ctx, dcs.Leader{}) {
		t.Error("owner UpdateLeader = false, want true")
	}
	if s2.UpdateLeader(ctx, dcs.Leader{}) {
		t.Error("non-owner UpdateLeader = true, want false")
	}

	// Only the owner can delete the leader key.
	if s2.DeleteLeader(ctx, dcs.Leader{}) {
		t.Error("non-owner DeleteLeader = true, want false")
	}
	if !s1.DeleteLeader(ctx, dcs.Leader{}) {
		t.Error("owner DeleteLeader = false, want true")
	}
	if _, _, ok := s1.Value(dcs.NewPaths("service", "beta", "node1").Leader); ok {
		t.Error("leader key still exists after DeleteLeader")
	}
}

func TestStoreUpdateLeaderReacquires(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, s2, _ := testStores(t)

	// When the leader key has disappeared, the owner re-acquires it instead
	// of failing, like the etcd backend does on EtcdKeyNotFound.
	if !s1.UpdateLeader(ctx, dcs.Leader{}) {
		t.Error("UpdateLeader on a missing key = false, want true (re-acquired)")
	}
	if value, _, _ := s1.Value(s1.paths.Leader); value != "node1" {
		t.Errorf("leader key = %q, want node1", value)
	}

	// TakeLeader overwrites the existing key (bootstrap only).
	if !s2.TakeLeader(ctx) {
		t.Error("TakeLeader = false, want true")
	}
	if value, _, _ := s1.Value(s1.paths.Leader); value != "node2" {
		t.Errorf("leader key = %q after TakeLeader, want node2", value)
	}
}

func TestStoreTTLExpiry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, s2, advance := testStores(t)

	if !s1.TakeLeader(ctx) {
		t.Fatal("TakeLeader = false")
	}
	cluster, err := s2.LoadCluster(ctx)
	if err != nil || cluster.Leader == nil || cluster.Leader.Name() != "node1" {
		t.Fatalf("LoadCluster = %+v, %v; want node1 as leader", cluster, err)
	}

	// Still there one moment before the TTL, gone right at its end.
	advance(29 * time.Second)
	cluster, err = s2.LoadCluster(ctx)
	if err != nil || cluster.Leader == nil {
		t.Fatalf("leader key expired too early: %+v, %v", cluster, err)
	}
	advance(time.Second)
	cluster, err = s2.LoadCluster(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cluster.Leader != nil {
		t.Errorf("leader key still present after its TTL: %+v", cluster.Leader)
	}

	// An expired leader key can be taken by another node.
	if !s2.AttemptToAcquireLeader(ctx) {
		t.Error("AttemptToAcquireLeader after expiry = false, want true")
	}
}

func TestStoreInitialize(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, _, _ := testStores(t)

	if !s1.Initialize(ctx, true, "") {
		t.Error("Initialize(create_new) = false, want true")
	}
	if s1.Initialize(ctx, true, "") {
		t.Error("second Initialize(create_new) = true, want false (the race is lost)")
	}
	// Updating the system id requires the key to exist.
	fresh := New(NewState(), "node1", s1.paths)
	if fresh.Initialize(ctx, false, "123") {
		t.Error("Initialize(update) on a missing key = true, want false")
	}
	if !s1.Initialize(ctx, false, "123") {
		t.Error("Initialize(update) = false, want true")
	}
	if value, _, ok := s1.Value(s1.paths.Initialize); !ok || value != "123" {
		t.Errorf("initialize key = %q, want \"123\"", value)
	}
	if !s1.CancelInitialization(ctx) {
		t.Error("CancelInitialization = false, want true")
	}
	if _, _, ok := s1.Value(s1.paths.Initialize); ok {
		t.Error("initialize key still present after CancelInitialization")
	}
	if s1.CancelInitialization(ctx) {
		t.Error("CancelInitialization of a missing key = true, want false")
	}
}

func TestStoreConditionalWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, _, _ := testStores(t)

	if !s1.SetFailoverValue(ctx, `{"leader": "a"}`, "") {
		t.Fatal("SetFailoverValue = false")
	}
	_, version, _ := s1.Value(s1.paths.Failover)
	if s1.SetFailoverValue(ctx, `{"leader": "b"}`, "999") {
		t.Error("SetFailoverValue with a stale version = true, want false")
	}
	if !s1.SetFailoverValue(ctx, `{"leader": "b"}`, version) {
		t.Error("SetFailoverValue with the current version = false, want true")
	}
	if value, _, _ := s1.Value(s1.paths.Failover); value != `{"leader": "b"}` {
		t.Errorf("failover key = %q", value)
	}

	if !s1.SetConfigValue(ctx, "{}", "") {
		t.Fatal("SetConfigValue = false")
	}
	_, version, _ = s1.Value(s1.paths.Config)
	if s1.SetConfigValue(ctx, `{"a": 1}`, "999") {
		t.Error("SetConfigValue with a stale version = true, want false")
	}
	if !s1.SetConfigValue(ctx, `{"a": 1}`, version) {
		t.Error("SetConfigValue with the current version = false, want true")
	}

	// Sync state writes return the version of the new key and honor the
	// condition on delete.
	v1, ok := s1.SetSyncStateValue(ctx, `{"leader": "a"}`, "")
	if !ok || v1 == "" {
		t.Fatalf("SetSyncStateValue = %q, %v", v1, ok)
	}
	if _, ok := s1.SetSyncStateValue(ctx, "{}", "999"); ok {
		t.Error("SetSyncStateValue with a stale version = true, want false")
	}
	if s1.DeleteSyncState(ctx, "999") {
		t.Error("DeleteSyncState with a stale version = true, want false")
	}
	if !s1.DeleteSyncState(ctx, "") {
		t.Error("DeleteSyncState = false, want true")
	}
	if s1.DeleteSyncState(ctx, "") {
		t.Error("DeleteSyncState of a missing key = true, want false")
	}
}

func TestStoreMemberKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, s2, advance := testStores(t)

	if !s1.TouchMember(ctx, map[string]any{"state": "running"}) {
		t.Fatal("TouchMember = false")
	}
	cluster, err := s2.LoadCluster(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(cluster.Members) != 1 || cluster.Members[0].Name != "node1" || cluster.Members[0].State() != "running" {
		t.Errorf("members = %+v", cluster.Members)
	}
	// The member key carries the TTL as its session, like etcd.
	if string(cluster.Members[0].Session) != "30" {
		t.Errorf("member session = %q, want \"30\"", cluster.Members[0].Session)
	}

	// Member keys expire with the TTL.
	advance(31 * time.Second)
	cluster, err = s2.LoadCluster(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(cluster.Members) != 0 {
		t.Errorf("members = %+v, want the expired member key gone", cluster.Members)
	}
}

func TestStoreDeleteCluster(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, _, _ := testStores(t)

	s1.TakeLeader(ctx)
	s1.TouchMember(ctx, map[string]any{})
	s1.Initialize(ctx, true, "")
	s1.SetHistoryValue(ctx, "[]")
	if !s1.DeleteCluster(ctx) {
		t.Fatal("DeleteCluster = false")
	}
	if _, _, ok := s1.Value(s1.paths.Leader); ok {
		t.Error("leader key still present")
	}
	if _, _, ok := s1.Value(s1.paths.Member); ok {
		t.Error("member key still present")
	}
	cluster, err := s1.LoadCluster(ctx)
	if err != nil || !cluster.IsEmpty() {
		t.Errorf("LoadCluster after DeleteCluster = %+v, %v; want empty", cluster, err)
	}
	if s1.DeleteCluster(ctx) {
		t.Error("DeleteCluster of an empty cluster = true, want false")
	}
}

func TestStoreErrorInjection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, s1, _, _ := testStores(t)

	injected := errors.New("connection refused")
	s1.Err = injected
	if _, err := s1.LoadCluster(ctx); err == nil {
		t.Fatal("LoadCluster with Err set: want an error")
	} else if !errors.Is(err, injected) {
		t.Errorf("LoadCluster error = %v, want it to wrap the injected one", err)
	}
	if s1.AttemptToAcquireLeader(ctx) {
		t.Error("AttemptToAcquireLeader with Err set = true, want false")
	}
	if s1.TakeLeader(ctx) {
		t.Error("TakeLeader with Err set = true, want false")
	}
	if s1.TouchMember(ctx, map[string]any{}) {
		t.Error("TouchMember with Err set = true, want false")
	}
}

func TestStoreContextCancellation(t *testing.T) {
	t.Parallel()
	_, s1, _, _ := testStores(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s1.LoadCluster(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("LoadCluster with a cancelled context = %v, want context.Canceled", err)
	}
	if s1.TakeLeader(ctx) {
		t.Error("TakeLeader with a cancelled context = true, want false")
	}
}
