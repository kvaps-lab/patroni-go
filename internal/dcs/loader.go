package dcs

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

// Node is a single key/value pair of a cluster as returned by a recursive
// read of a tree-based DCS. It carries the metadata the etcd loader consumes.
type Node struct {
	Value         string
	ModifiedIndex uint64
	// Session holds the session/lease metadata associated with the key; the
	// etcd backend exposes the key TTL here (as the stringified number of
	// seconds), other backends put their session or lease identifier.
	Session Session
}

// ClusterFromNodes builds a Cluster from the entries found below the cluster
// root, keyed by path relative to the root without a leading slash (e.g.
// "leader", "members/node1"). index is the global revision of the read and is
// used to compute the leader key version. It ports the _cluster_from_nodes
// helpers shared by the etcd, consul and zookeeper backends: members are the
// direct children of members/ in lexicographic order, the /status key falls
// back to the legacy optime/leader key, and an unparseable scheduled_at in
// the failover key fails the whole load, like the exception upstream raises.
func ClusterFromNodes(index uint64, nodes map[string]Node) (Cluster, error) {
	cluster := EmptyCluster()

	if n, ok := nodes["initialize"]; ok {
		value := n.Value
		cluster.Initialize = &value
	}

	if n, ok := nodes["config"]; ok {
		config := ParseClusterConfig(itov(n.ModifiedIndex), n.Value, "")
		cluster.Config = &config
	}

	if n, ok := nodes["history"]; ok {
		history := ParseTimelineHistory(itov(n.ModifiedIndex), n.Value)
		cluster.History = &history
	}

	// Last known leader LSN and slots; the legacy optime/leader key is a
	// fallback for clusters with members older than Patroni 2.1.0.
	if n, ok := nodes["status"]; ok {
		cluster.Status = ParseStatus(n.Value)
	} else if n, ok := nodes["optime/leader"]; ok {
		cluster.Status = ParseStatus(n.Value)
	}

	// etcd returns leaves in lexicographic key order; the member order is
	// observable (e.g. through the retain-slots bookkeeping), so keep it
	// deterministic rather than iterating the map at random.
	memberKeys := make([]string, 0, len(nodes))
	for key := range nodes {
		if strings.HasPrefix(key, "members/") && strings.Count(key, "/") == 1 {
			memberKeys = append(memberKeys, key)
		}
	}
	slices.Sort(memberKeys)
	for _, key := range memberKeys {
		n := nodes[key]
		cluster.Members = append(cluster.Members,
			ParseMember(itov(n.ModifiedIndex), key[len("members/"):], n.Session, n.Value))
	}

	if n, ok := nodes["leader"]; ok {
		// The leader key holds only the member name; the full member data
		// comes from the matching members/ entry when it exists.
		member := Member{Name: n.Value, Data: map[string]any{}}
		for _, m := range cluster.Members {
			if m.Name == n.Value {
				member = m
				break
			}
		}
		version := index
		if n.ModifiedIndex >= index {
			version = n.ModifiedIndex + 1
		}
		leader := Leader{Version: itov(version), Session: n.Session, Member: member}
		cluster.Leader = &leader
	}

	if n, ok := nodes["failover"]; ok {
		failover, err := ParseFailover(itov(n.ModifiedIndex), n.Value)
		if err != nil {
			return Cluster{}, err
		}
		cluster.Failover = &failover
	}

	if n, ok := nodes["sync"]; ok {
		cluster.Sync = ParseSyncState(itov(n.ModifiedIndex), n.Value)
	}

	if n, ok := nodes["failsafe"]; ok {
		cluster.Failsafe = parseFailsafe(n.Value)
	}

	return cluster, nil
}

// parseFailsafe decodes the /failsafe key; anything that is not a JSON object
// with string values yields nil, mirroring the try/except around json.loads
// in the etcd loader (upstream would keep a decoded JSON list here).
func parseFailsafe(value string) map[string]string {
	var parsed map[string]string
	if err := json.Unmarshal([]byte(value), &parsed); err != nil {
		return nil
	}
	return parsed
}

// IsLogicalSlot reports whether value is a permanent logical replication slot
// configuration, mirroring Cluster.is_logical_slot(): a mapping whose type
// (default "logical") is "logical" and which has both a database and a
// plugin.
func IsLogicalSlot(value any) bool {
	m, ok := value.(map[string]any)
	if !ok {
		return false
	}
	if raw, present := m["type"]; present {
		t, ok := raw.(string)
		if !ok || t != "logical" {
			return false
		}
	}
	return truthy(m["database"]) && truthy(m["plugin"])
}

// IsPhysicalSlot reports whether value is a permanent physical replication
// slot configuration, mirroring Cluster.is_physical_slot(): empty values
// count as physical, and a mapping qualifies when it is not logical and its
// type (default "physical") is "physical".
func IsPhysicalSlot(value any) bool {
	if !truthy(value) {
		return true
	}
	m, ok := value.(map[string]any)
	if !ok || IsLogicalSlot(value) {
		return false
	}
	if raw, present := m["type"]; present {
		t, ok := raw.(string)
		return ok && t == "physical"
	}
	return true
}

// PermanentSlots returns the permanent replication slots from the cluster's
// dynamic configuration, mirroring GlobalConfig.permanent_slots: the first
// truthy value among permanent_replication_slots, permanent_slots and the
// legacy slots key. It is empty when the cluster has no dynamic configuration.
func PermanentSlots(config *ClusterConfig) map[string]any {
	if config == nil {
		return map[string]any{}
	}
	for _, key := range []string{"permanent_replication_slots", "permanent_slots", "slots"} {
		if m, ok := config.Data[key].(map[string]any); ok && len(m) > 0 {
			return m
		}
	}
	return map[string]any{}
}

// PermanentPhysicalSlots returns the configured permanent slots of the
// physical type, mirroring Cluster.permanent_physical_slots: an empty mapping
// when the cluster has no dynamic configuration.
func (c Cluster) PermanentPhysicalSlots() map[string]any {
	ret := map[string]any{}
	for name, value := range PermanentSlots(c.Config) {
		if IsPhysicalSlot(value) {
			ret[name] = value
		}
	}
	return ret
}

// itov renders an unsigned revision the way the DCS-agnostic model stores it.
func itov(v uint64) Version {
	return Version(strconv.FormatUint(v, 10))
}
