package dcs

import (
	"reflect"
	"testing"
)

// The expectations in this file pin the observable behaviour of the
// _cluster_from_nodes helpers of the etcd/consul/zookeeper backends in
// patroni/dcs/.

func TestClusterFromNodesEmpty(t *testing.T) {
	t.Parallel()
	for _, nodes := range []map[string]Node{nil, {}} {
		cluster, err := ClusterFromNodes(1, nodes)
		if err != nil {
			t.Fatalf("ClusterFromNodes(empty) error: %v", err)
		}
		if !cluster.IsEmpty() {
			t.Errorf("ClusterFromNodes(empty) = %+v, want an empty cluster", cluster)
		}
	}
}

func TestClusterFromNodes(t *testing.T) {
	t.Parallel()
	nodes := map[string]Node{
		"initialize":           {Value: "123"},
		"config":               {Value: `{"ttl": 30}`, ModifiedIndex: 2},
		"history":              {Value: `[[1, 100, "no recovery target specified"]]`, ModifiedIndex: 3},
		"status":               {Value: `{"optime": 100}`, ModifiedIndex: 4},
		"optime/leader":        {Value: "999"}, // superseded by the status key
		"members/node2":        {Value: "{", ModifiedIndex: 6, Session: "30"},
		"members/node1":        {Value: `{"conn_url": "postgres://a/b", "api_url": "http://a:8008"}`, ModifiedIndex: 5, Session: "30"},
		"members/node1/leader": {Value: "nested keys are not members", ModifiedIndex: 7},
		"leader":               {Value: "node1", ModifiedIndex: 8, Session: "30"},
		"failover":             {Value: `{"leader": "l", "member": "m"}`, ModifiedIndex: 9},
		"sync":                 {Value: `{"leader": "node1", "quorum": 1, "sync_standby": "node2"}`, ModifiedIndex: 10},
		"failsafe":             {Value: `{"node1": "http://1"}`},
	}
	cluster, err := ClusterFromNodes(10, nodes)
	if err != nil {
		t.Fatalf("ClusterFromNodes error: %v", err)
	}

	if cluster.Initialize == nil || *cluster.Initialize != "123" {
		t.Errorf("Initialize = %v, want pointer to \"123\"", cluster.Initialize)
	}
	if cluster.Config == nil || cluster.Config.Version != "2" || cluster.Config.ModifyVersion != "2" {
		t.Errorf("Config = %+v, want version and modifyVersion 2", cluster.Config)
	}
	if got := cluster.Config.Data["ttl"]; got != float64(30) {
		t.Errorf("Config.Data[ttl] = %v, want 30", got)
	}
	if cluster.History == nil || cluster.History.Version != "3" {
		t.Errorf("History = %+v, want version 3", cluster.History)
	}
	if cluster.Status.LastLSN != 100 {
		t.Errorf("Status.LastLSN = %d, want 100 (the status key wins over optime/leader)", cluster.Status.LastLSN)
	}

	// Members are the direct children of members/, in lexicographic order;
	// nested keys are not members. Their session carries the key TTL, like
	// the etcd backend exposes node.ttl.
	if len(cluster.Members) != 2 {
		t.Fatalf("Members = %v, want 2", cluster.Members)
	}
	if cluster.Members[0].Name != "node1" || cluster.Members[0].Version != "5" || string(cluster.Members[0].Session) != "30" {
		t.Errorf("Members[0] = %+v", cluster.Members[0])
	}
	if cluster.Members[1].Name != "node2" || len(cluster.Members[1].Data) != 0 {
		t.Errorf("Members[1] = %+v, want empty data for the unparseable value", cluster.Members[1])
	}

	// The leader resolves to the published member, and its version is the
	// global revision because it is newer than the key.
	if cluster.Leader == nil {
		t.Fatal("Leader is nil")
	}
	if cluster.Leader.Name() != "node1" || cluster.Leader.Member.ConnURL() != "postgres://a/b" {
		t.Errorf("Leader.Member = %+v, want the node1 member data", cluster.Leader.Member)
	}
	if cluster.Leader.Version != "10" || string(cluster.Leader.Session) != "30" {
		t.Errorf("Leader version/session = %q/%q, want \"10\"/\"30\"", cluster.Leader.Version, cluster.Leader.Session)
	}

	if cluster.Failover == nil || cluster.Failover.Leader != "l" || cluster.Failover.Candidate != "m" || cluster.Failover.Version != "9" {
		t.Errorf("Failover = %+v", cluster.Failover)
	}
	if cluster.Sync.Leader != "node1" || cluster.Sync.Quorum != 1 || cluster.Sync.Version != "10" {
		t.Errorf("Sync = %+v", cluster.Sync)
	}
	if !reflect.DeepEqual(cluster.Failsafe, map[string]string{"node1": "http://1"}) {
		t.Errorf("Failsafe = %v", cluster.Failsafe)
	}
}

func TestClusterFromNodesLeaderWithoutMember(t *testing.T) {
	t.Parallel()
	nodes := map[string]Node{
		"leader": {Value: "ghost", ModifiedIndex: 8, Session: "30"},
	}
	cluster, err := ClusterFromNodes(8, nodes)
	if err != nil {
		t.Fatalf("ClusterFromNodes error: %v", err)
	}
	if cluster.Leader == nil {
		t.Fatal("Leader is nil")
	}
	if cluster.Leader.Name() != "ghost" || cluster.Leader.Member.ConnURL() != "" || len(cluster.Leader.Member.Data) != 0 {
		t.Errorf("Leader.Member = %+v, want a bare member named ghost", cluster.Leader.Member)
	}
	// The leader key is newer than the global revision: the version is the
	// key index plus one.
	if cluster.Leader.Version != "9" {
		t.Errorf("Leader.Version = %q, want \"9\"", cluster.Leader.Version)
	}
}

func TestClusterFromNodesStatusFallback(t *testing.T) {
	t.Parallel()
	nodes := map[string]Node{
		"optime/leader": {Value: "999", ModifiedIndex: 3},
	}
	cluster, err := ClusterFromNodes(3, nodes)
	if err != nil {
		t.Fatalf("ClusterFromNodes error: %v", err)
	}
	if cluster.Status.LastLSN != 999 {
		t.Errorf("Status.LastLSN = %d, want 999 from the legacy key", cluster.Status.LastLSN)
	}
}

func TestClusterFromNodesFailsafe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		value string
		want  map[string]string
	}{
		{`{"a": "b"}`, map[string]string{"a": "b"}},
		{"{", nil},
		{"[1, 2]", nil}, // upstream would keep the decoded list
		{"null", nil},
	} {
		cluster, err := ClusterFromNodes(1, map[string]Node{"failsafe": {Value: tc.value}})
		if err != nil {
			t.Fatalf("failsafe %q: %v", tc.value, err)
		}
		if !reflect.DeepEqual(cluster.Failsafe, tc.want) {
			t.Errorf("failsafe %q = %v, want %v", tc.value, cluster.Failsafe, tc.want)
		}
	}
}

func TestClusterFromNodesBadFailover(t *testing.T) {
	t.Parallel()
	// An unparseable scheduled_at makes the whole cluster load fail, like
	// the exception dateutil raises while building the Cluster upstream.
	nodes := map[string]Node{
		"failover": {Value: `{"leader": "l", "scheduled_at": "not a date"}`},
	}
	if _, err := ClusterFromNodes(1, nodes); err == nil {
		t.Error("ClusterFromNodes with a bad scheduled_at: want an error")
	}
}

func TestClusterFromNodesEmptyInitialize(t *testing.T) {
	t.Parallel()
	// The initialize key exists but has no system id yet: the pointer is
	// set to the empty string, not nil.
	cluster, err := ClusterFromNodes(1, map[string]Node{"initialize": {Value: ""}})
	if err != nil {
		t.Fatalf("ClusterFromNodes error: %v", err)
	}
	if cluster.Initialize == nil || *cluster.Initialize != "" {
		t.Errorf("Initialize = %v, want pointer to \"\"", cluster.Initialize)
	}
}

func TestSlotTypes(t *testing.T) {
	t.Parallel()
	physical := []any{
		nil,
		"",
		map[string]any{},
		map[string]any{"type": "physical"},
	}
	for _, v := range physical {
		if !IsPhysicalSlot(v) {
			t.Errorf("IsPhysicalSlot(%v) = false, want true", v)
		}
	}
	notPhysical := []any{123, true, map[string]any{"type": "logical", "database": "db", "plugin": "p"}}
	for _, v := range notPhysical {
		if IsPhysicalSlot(v) {
			t.Errorf("IsPhysicalSlot(%v) = true, want false", v)
		}
	}
	logical := []any{
		map[string]any{"database": "db", "plugin": "p"}, // type defaults to logical
		map[string]any{"type": "logical", "database": "db", "plugin": "p"},
	}
	for _, v := range logical {
		if !IsLogicalSlot(v) {
			t.Errorf("IsLogicalSlot(%v) = false, want true", v)
		}
	}
	notLogical := []any{
		nil,
		"plugin",
		map[string]any{"type": "logical"}, // no database/plugin
		map[string]any{"type": "logical", "database": "db"}, // no plugin
		map[string]any{"type": "physical", "database": "db", "plugin": "p"},
	}
	for _, v := range notLogical {
		if IsLogicalSlot(v) {
			t.Errorf("IsLogicalSlot(%v) = true, want false", v)
		}
	}
}

func TestPermanentSlots(t *testing.T) {
	t.Parallel()
	// No dynamic configuration: nothing.
	if got := (Cluster{}).PermanentPhysicalSlots(); len(got) != 0 {
		t.Errorf("PermanentPhysicalSlots without config = %v, want empty", got)
	}
	// The first truthy value wins; an empty mapping falls through.
	config := &ClusterConfig{Data: map[string]any{
		"permanent_slots":             map[string]any{},
		"slots":                       map[string]any{"legacy": nil},
		"permanent_replication_slots": map[string]any{"phys": nil, "log": map[string]any{"type": "logical", "database": "d", "plugin": "p"}},
	}}
	got := (Cluster{Config: config}).PermanentPhysicalSlots()
	want := map[string]any{"phys": nil}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("PermanentPhysicalSlots = %v, want %v", got, want)
	}
}
