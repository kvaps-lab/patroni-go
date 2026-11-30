package dcs

import (
	"reflect"
	"testing"
)

func TestTagsNofailover(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		tags Tags
		want bool
	}{
		{"empty", Tags{}, false},
		{"nofailover true", Tags{"nofailover": true}, true},
		{"nofailover false", Tags{"nofailover": false}, false},
		{"nofailover nil falls back to priority", Tags{"nofailover": nil, "failover_priority": 0}, true},
		{"zero priority", Tags{"failover_priority": 0}, true},
		{"negative priority", Tags{"failover_priority": -1}, true},
		{"positive priority", Tags{"failover_priority": 5}, false},
		{"string priority", Tags{"failover_priority": "2"}, false},
		{"invalid priority", Tags{"failover_priority": "nonsense"}, false},
		// The boolean tag takes precedence over the priority tag.
		{"false nofailover with zero priority", Tags{"nofailover": false, "failover_priority": 0}, false},
		{"true nofailover with priority", Tags{"nofailover": true, "failover_priority": 10}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := tt.tags.Nofailover(); got != tt.want {
				t.Errorf("%v.Nofailover() = %t, want %t", tt.tags, got, tt.want)
			}
		})
	}
}

func TestTagsFailoverPriority(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		tags Tags
		want int
	}{
		{"empty defaults to 1", Tags{}, 1},
		{"nofailover true maps to 0", Tags{"nofailover": true}, 0},
		{"nofailover false defaults to 1", Tags{"nofailover": false}, 1},
		{"explicit priority", Tags{"failover_priority": 10}, 10},
		{"zero priority", Tags{"failover_priority": 0}, 0},
		{"priority with false nofailover", Tags{"nofailover": false, "failover_priority": 3}, 3},
		{"invalid priority defaults to 1", Tags{"failover_priority": "bad"}, 1},
		{"bool priority is invalid", Tags{"failover_priority": true}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := tt.tags.FailoverPriority(); got != tt.want {
				t.Errorf("%v.FailoverPriority() = %d, want %d", tt.tags, got, tt.want)
			}
		})
	}
}

func TestTagsNosyncAndSyncPriority(t *testing.T) {
	t.Parallel()
	if !((Tags{"nosync": true}).Nosync()) {
		t.Error("nosync=true should make Nosync() true")
	}
	if (Tags{"sync_priority": 1}).Nosync() {
		t.Error("positive sync_priority should not make Nosync() true")
	}
	if !((Tags{"sync_priority": 0}).Nosync()) {
		t.Error("zero sync_priority should make Nosync() true")
	}
	if got := (Tags{"nosync": true, "sync_priority": 7}).SyncPriority(); got != 0 {
		t.Errorf("SyncPriority() with nosync=true = %d, want 0", got)
	}
	if got := (Tags{"sync_priority": 7}).SyncPriority(); got != 7 {
		t.Errorf("SyncPriority() = %d, want 7", got)
	}
	if got := (Tags{}).SyncPriority(); got != 1 {
		t.Errorf("SyncPriority() of empty tags = %d, want 1", got)
	}
}

func TestTagsSimple(t *testing.T) {
	t.Parallel()
	if (Tags{}).Clonefrom() || (Tags{}).Noloadbalance() || (Tags{}).Nostream() {
		t.Error("empty tags should have all boolean tags disabled")
	}
	if !(Tags{"clonefrom": true}).Clonefrom() {
		t.Error("clonefrom=true should make Clonefrom() true")
	}
	// Old-style tags apply plain truthiness.
	if !(Tags{"clonefrom": "yes"}).Clonefrom() {
		t.Error("truthy string clonefrom should make Clonefrom() true")
	}
	if !(Tags{"noloadbalance": 1.0}).Noloadbalance() {
		t.Error("truthy noloadbalance should make Noloadbalance() true")
	}
	// nostream goes through ParseBool.
	if !(Tags{"nostream": "yes"}).Nostream() {
		t.Error("nostream=yes should make Nostream() true")
	}
	if (Tags{"nostream": "junk"}).Nostream() {
		t.Error("unparseable nostream should make Nostream() false")
	}
	if got := (Tags{"replicatefrom": "node1"}).Replicatefrom(); got != "node1" {
		t.Errorf("Replicatefrom() = %q, want node1", got)
	}
	if got := (Tags{}).Replicatefrom(); got != "" {
		t.Errorf("Replicatefrom() of empty tags = %q, want empty", got)
	}
}

func TestTagsFilter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		tags Tags
		want Tags
	}{
		{
			"disabled predefined tags dropped, custom kept",
			Tags{"clonefrom": true, "custom": "x", "nofailover": false},
			Tags{"clonefrom": true, "custom": "x"},
		},
		{
			"nofailover kept when failover_priority defined",
			Tags{"nofailover": false, "failover_priority": 1},
			Tags{"nofailover": false, "failover_priority": 1},
		},
		{
			"nosync kept when sync_priority defined",
			Tags{"nosync": nil, "sync_priority": 0},
			Tags{"nosync": nil, "sync_priority": 0},
		},
		{
			"falsy predefined and custom values",
			Tags{"nostream": false, "noloadbalance": 0, "other": nil, "empty": ""},
			Tags{"other": nil, "empty": ""},
		},
		{
			"enabled predefined tags kept",
			Tags{"clonefrom": true, "nostream": true},
			Tags{"clonefrom": true, "nostream": true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := tt.tags.Filter(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("%v.Filter() = %v, want %v", tt.tags, got, tt.want)
			}
		})
	}
}
