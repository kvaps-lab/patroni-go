package dcs

// Tags holds the tags of a cluster member and provides the derived boolean
// and priority values Patroni computes from them. Ported from
// patroni/tags.py.
//
// Due to backward-compatibility reasons, old tags have a less strict type
// conversion than new ones: the predefined boolean tags accept any value and
// apply Python truthiness, while nostream goes through ParseBool.
type Tags map[string]any

// Clonefrom reports whether the clonefrom tag is set to a truthy value.
func (t Tags) Clonefrom() bool {
	return truthy(t["clonefrom"])
}

// Nofailover reports whether the node is not allowed to become primary.
// The boolean tag takes precedence; when it is absent, a failover_priority
// of zero or below disables failover.
func (t Tags) Nofailover() bool {
	return t.boolTag("nofailover", "failover_priority")
}

// FailoverPriority returns the failover_priority tag if defined, otherwise a
// value derived from nofailover: 0 when nofailover is truthy, 1 otherwise.
func (t Tags) FailoverPriority() int {
	return t.priorityTag("nofailover", "failover_priority")
}

// Noloadbalance reports whether the noloadbalance tag is truthy.
func (t Tags) Noloadbalance() bool {
	return truthy(t["noloadbalance"])
}

// Nosync reports whether the node is not allowed to become synchronous.
// The boolean tag takes precedence; when it is absent, a sync_priority of
// zero or below disables synchronous replication for the node.
func (t Tags) Nosync() bool {
	return t.boolTag("nosync", "sync_priority")
}

// SyncPriority returns the sync_priority tag if defined, otherwise a value
// derived from nosync: 0 when nosync is truthy, 1 otherwise.
func (t Tags) SyncPriority() int {
	return t.priorityTag("nosync", "sync_priority")
}

// Replicatefrom returns the name of the member this node should replicate
// from, or "" when the replicatefrom tag is not set.
func (t Tags) Replicatefrom() string {
	s, _ := t["replicatefrom"].(string)
	return s
}

// Nostream reports whether WAL streaming is disabled for the node. The value
// is parsed with ParseBool; unparseable values count as false.
func (t Tags) Nostream() bool {
	v, ok := ParseBool(t["nostream"])
	return ok && v
}

// Filter returns the tags as they should be published, mirroring Patroni's
// _filter_tags(): custom tags are always kept, while the predefined boolean
// tags are only kept when truthy — except that nofailover is kept whenever
// failover_priority is defined and nosync whenever sync_priority is defined,
// because both values are needed to detect contradictory configuration.
func (t Tags) Filter() Tags {
	ret := make(Tags, len(t))
	for tag, value := range t {
		keep := true
		switch tag {
		case "clonefrom", "noloadbalance", "nostream":
			keep = truthy(value)
		case "nofailover":
			_, hasPriority := t["failover_priority"]
			keep = truthy(value) || hasPriority
		case "nosync":
			_, hasPriority := t["sync_priority"]
			keep = truthy(value) || hasPriority
		}
		if keep {
			ret[tag] = value
		}
	}
	return ret
}

func (t Tags) boolTag(boolName, priorityName string) bool {
	if v, ok := t[boolName]; ok && v != nil {
		// The value of the boolean tag takes precedence over the
		// priority tag.
		return truthy(v)
	}
	priority, ok := ParseInt(t[priorityName])
	return ok && priority <= 0
}

func (t Tags) priorityTag(boolName, priorityName string) int {
	if truthy(t[boolName]) {
		return 0
	}
	priority, ok := ParseInt(t[priorityName])
	if !ok {
		return 1
	}
	return int(priority)
}
