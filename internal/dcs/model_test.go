package dcs

import (
	"encoding/json"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

// The expectations in this file pin the observable behaviour of the upstream
// classes in patroni/dcs/__init__.py, including their documented doctests.

// jsonMap decodes a JSON object the way a DCS loader would, so numbers arrive
// as float64 exactly like in production use.
func jsonMap(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatalf("invalid test JSON %q: %v", s, err)
	}
	return m
}

func memberWithData(t *testing.T, name, data string) Member {
	t.Helper()
	return Member{Name: name, Data: jsonMap(t, data)}
}

func TestParseMember(t *testing.T) {
	t.Parallel()
	m := ParseMember("1", "node1", "s1", `{"conn_url": "postgres://foo@bar/postgres"}`)
	if m.Version != "1" || m.Name != "node1" || m.Session != "s1" {
		t.Errorf("metadata not preserved: %+v", m)
	}
	if got := m.ConnURL(); got != "postgres://foo@bar/postgres" {
		t.Errorf("ConnURL() = %q", got)
	}

	// A legacy postgres:// value is split into conn_url and api_url.
	m = ParseMember("1", "node1", "", "postgres://foo@bar/postgres?application_name=http://bar:8008")
	if got := m.ConnURL(); got != "postgres://foo@bar/postgres" {
		t.Errorf("legacy ConnURL() = %q", got)
	}
	if got := m.APIURL(); got != "http://bar:8008" {
		t.Errorf("legacy APIURL() = %q", got)
	}

	// Unparseable values yield an empty data map (upstream doctest: '{').
	for _, value := range []string{"{", "", "null", "[1, 2]", "123"} {
		m = ParseMember("1", "node1", "", value)
		if len(m.Data) != 0 {
			t.Errorf("ParseMember(%q).Data = %v, want empty", value, m.Data)
		}
	}
}

func TestMemberConnURL(t *testing.T) {
	t.Parallel()
	// conn_url from conn_kwargs, with the default port.
	m := Member{Data: map[string]any{"conn_kwargs": map[string]any{"host": "example.com"}}}
	if got := m.ConnURL(); got != "postgresql://example.com:5432" {
		t.Errorf("ConnURL() from conn_kwargs = %q", got)
	}
	m = Member{Data: map[string]any{"conn_kwargs": map[string]any{"host": "::1", "port": 5433.0}}}
	if got := m.ConnURL(); got != "postgresql://[::1]:5433" {
		t.Errorf("ConnURL() IPv6 = %q", got)
	}
	// Neither conn_url nor conn_kwargs.
	m = Member{Data: map[string]any{}}
	if got := m.ConnURL(); got != "" {
		t.Errorf("ConnURL() without data = %q, want empty", got)
	}
}

func TestMemberConnKwargs(t *testing.T) {
	t.Parallel()
	// From conn_kwargs, merged over the host/port/dbname defaults.
	m := memberWithData(t, "n", `{"conn_kwargs": {"host": "h1", "port": 5433, "user": "u"}}`)
	got := m.ConnKwargs(nil)
	want := map[string]any{"host": "h1", "port": 5433.0, "dbname": nil, "user": "u"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ConnKwargs() = %v, want %v", got, want)
	}

	// From conn_url: hostname is lowercased, port defaults to 5432 and
	// dbname is the URL path without the leading slash.
	m = memberWithData(t, "n", `{"conn_url": "postgres://user:pass@HOST.Example.com/mydb"}`)
	got = m.ConnKwargs(nil)
	want = map[string]any{"host": "host.example.com", "port": 5432, "dbname": "mydb"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ConnKwargs() from conn_url = %v, want %v", got, want)
	}

	// auth parameters are merged; options and connect_timeout are skipped
	// to prevent injection, nil values are dropped, username becomes user.
	m = memberWithData(t, "n", `{"conn_url": "postgres://u@h:5433/db"}`)
	got = m.ConnKwargs(map[string]any{
		"username": "admin", "password": "secret", "options": "-c x=y",
		"connect_timeout": 3, "sslmode": nil,
	})
	want = map[string]any{"host": "h", "port": 5433, "dbname": "db", "user": "admin", "password": "secret"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ConnKwargs() with auth = %v, want %v", got, want)
	}

	// Without conn_url and conn_kwargs the result is empty.
	m = memberWithData(t, "n", `{}`)
	if got := m.ConnKwargs(map[string]any{"user": "x"}); len(got) != 0 {
		t.Errorf("ConnKwargs() without connection info = %v, want empty", got)
	}
}

func TestMemberEndpointURL(t *testing.T) {
	t.Parallel()
	m := memberWithData(t, "n", `{"api_url": "http://node1:8008/patroni?x=1"}`)
	if got := m.EndpointURL("/primary"); got != "http://node1:8008/primary" {
		t.Errorf("EndpointURL(/primary) = %q", got)
	}
	if got := m.EndpointURL(""); got != "http://node1:8008/patroni?x=1" {
		t.Errorf("EndpointURL(\"\") = %q", got)
	}
	m = memberWithData(t, "n", `{}`)
	if got := m.EndpointURL("/health"); got != "/health" {
		t.Errorf("EndpointURL without api_url = %q, want /health", got)
	}
}

func TestMemberStateAndVersion(t *testing.T) {
	t.Parallel()
	m := memberWithData(t, "n", `{}`)
	if got := m.State(); got != "unknown" {
		t.Errorf("State() default = %q, want unknown", got)
	}
	if m.IsRunning() {
		t.Error("IsRunning() should be false for unknown state")
	}
	m = memberWithData(t, "n", `{"state": "running"}`)
	if !m.IsRunning() {
		t.Error("IsRunning() should be true for running state")
	}

	// Upstream doctest: Member.from_node(1, '', '', '{"version":"1.2.3"}').patroni_version == (1, 2, 3)
	m = memberWithData(t, "n", `{"version": "1.2.3"}`)
	if got := m.PatroniVersion(); !reflect.DeepEqual(got, []int{1, 2, 3}) {
		t.Errorf("PatroniVersion() = %v, want [1 2 3]", got)
	}
	m = memberWithData(t, "n", `{"version": "z"}`)
	if got := m.PatroniVersion(); got != nil {
		t.Errorf("PatroniVersion() of 'z' = %v, want nil", got)
	}
	m = memberWithData(t, "n", `{}`)
	if got := m.PatroniVersion(); got != nil {
		t.Errorf("PatroniVersion() without version = %v, want nil", got)
	}
}

func TestMemberLSN(t *testing.T) {
	t.Parallel()
	// xlog_location is written as integer bytes; LSN() mirrors `member.lsn or 0`.
	m := memberWithData(t, "n", `{"xlog_location": 24633568, "receive_lsn": "100", "replay_lsn": null}`)
	if got := m.LSN(); got != 24633568 {
		t.Errorf("LSN() = %d", got)
	}
	if got := m.ReceiveLSN(); got != 100 {
		t.Errorf("ReceiveLSN() = %d", got)
	}
	if got := m.ReplayLSN(); got != 0 {
		t.Errorf("ReplayLSN() = %d, want 0 for null", got)
	}
}

func TestMemberCloneFrom(t *testing.T) {
	t.Parallel()
	m := memberWithData(t, "n", `{"tags": {"clonefrom": true}, "conn_url": "postgres://u@h/db"}`)
	if !m.CloneFrom() {
		t.Error("CloneFrom() should be true with clonefrom tag and conn_url")
	}
	m = memberWithData(t, "n", `{"tags": {"clonefrom": true}}`)
	if m.CloneFrom() {
		t.Error("CloneFrom() should be false without conn_url")
	}
	m = memberWithData(t, "n", `{"conn_url": "postgres://u@h/db"}`)
	if m.CloneFrom() {
		t.Error("CloneFrom() should be false without clonefrom tag")
	}
}

func TestCompareVersions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		a, b []int
		want int
	}{
		{[]int{1, 2, 3}, []int{1, 2, 3}, 0},
		{[]int{1, 2, 3}, []int{1, 10, 0}, -1},
		{[]int{2, 0, 0}, []int{1, 99, 99}, 1},
		{[]int{1, 5}, []int{1, 5, 6}, -1},
		{[]int{1, 5, 7}, []int{1, 5, 6}, 1},
	}
	for _, tt := range tests {
		got := CompareVersions(tt.a, tt.b)
		if (got < 0) != (tt.want < 0) || (got > 0) != (tt.want > 0) || (got == 0) != (tt.want == 0) {
			t.Errorf("CompareVersions(%v, %v) = %d, want sign of %d", tt.a, tt.b, got, tt.want)
		}
	}
}

func TestLeader(t *testing.T) {
	t.Parallel()
	l := Leader{Version: "1", Member: memberWithData(t, "leader1", `{"timeline": 5, "role": "primary"}`)}
	if got := l.Name(); got != "leader1" {
		t.Errorf("Name() = %q", got)
	}
	if tl, ok := l.Timeline(); !ok || tl != 5 {
		t.Errorf("Timeline() = (%d, %t), want (5, true)", tl, ok)
	}
	l = Leader{Version: "1", Member: memberWithData(t, "leader1", `{}`)}
	if _, ok := l.Timeline(); ok {
		t.Error("Timeline() should report absence")
	}
}

func TestLeaderCheckpointAfterPromote(t *testing.T) {
	t.Parallel()
	boolPtr := func(b bool) *bool { return &b }
	tests := []struct {
		name string
		data string
		want *bool
	}{
		// Upstream doctest: version 'z' is unparseable, result is None.
		{"unparseable version", `{"version": "z"}`, nil},
		{"no version", `{"role": "primary"}`, nil},
		// 1.5.6 is the last version not exposing checkpoint_after_promote.
		{"old version", `{"version": "1.5.6", "role": "primary"}`, nil},
		{"new primary without key", `{"version": "1.5.7", "role": "primary"}`, boolPtr(true)},
		{"new master without key", `{"version": "2.0.0", "role": "master"}`, boolPtr(true)},
		{"new replica", `{"version": "1.5.7", "role": "replica"}`, boolPtr(false)},
		{"key present", `{"version": "1.5.7", "role": "primary", "checkpoint_after_promote": false}`, boolPtr(false)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l := Leader{Member: memberWithData(t, "l", tt.data)}
			got := l.CheckpointAfterPromote()
			if (got == nil) != (tt.want == nil) || (got != nil && *got != *tt.want) {
				t.Errorf("CheckpointAfterPromote() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseFailover(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		value      any
		wantLeader string
		wantCand   string
	}{
		{"json leader", `{"leader": "cluster_leader"}`, "cluster_leader", ""},
		{"json leader and member", `{"leader": "l", "member": "c"}`, "l", "c"},
		{"map value", map[string]any{"leader": "x", "member": "y"}, "x", "y"},
		// JSON values that are not objects yield an empty Failover.
		{"json null", "null", "", ""},
		{"json number", "123", "", ""},
		{"json array", "[1, 2]", "", ""},
		{"json string", ` "str" `, "", ""},
		{"empty object", "{}", "", ""},
		{"nil", nil, "", ""},
		{"empty string", "", "", ""},
		// The legacy colon-separated format.
		{"legacy pair", "abc:def", "abc", "def"},
		{"legacy triple keeps first two", "a:b:c", "a", "b"},
		{"legacy empty candidate", "a:", "a", ""},
		{"legacy padded", " a : b ", "a", "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f, err := ParseFailover("1", tt.value)
			if err != nil {
				t.Fatalf("ParseFailover(%v) error: %v", tt.value, err)
			}
			if f.Leader != tt.wantLeader || f.Candidate != tt.wantCand {
				t.Errorf("ParseFailover(%v) = (%q, %q), want (%q, %q)",
					tt.value, f.Leader, f.Candidate, tt.wantLeader, tt.wantCand)
			}
		})
	}
}

func TestParseFailoverScheduledAt(t *testing.T) {
	t.Parallel()
	// Upstream doctest value.
	f, err := ParseFailover("1", `{"leader": "l", "member": "c", "scheduled_at": "2016-01-14T10:09:57.1394Z"}`)
	if err != nil {
		t.Fatalf("ParseFailover error: %v", err)
	}
	want := time.Date(2016, 1, 14, 10, 9, 57, 139400000, time.UTC)
	if f.ScheduledAt == nil || !f.ScheduledAt.Equal(want) {
		t.Errorf("ScheduledAt = %v, want %v", f.ScheduledAt, want)
	}

	// An unparseable scheduled_at is an error, like upstream's dateutil raising.
	if _, err := ParseFailover("1", `{"leader": "l", "scheduled_at": "garbage"}`); err == nil {
		t.Error("ParseFailover with garbage scheduled_at should fail")
	}
}

func TestFailoverIsEmpty(t *testing.T) {
	t.Parallel()
	// len(failover) == bool(leader) + bool(candidate) upstream.
	for _, tt := range []struct {
		f    Failover
		want bool
	}{
		{Failover{}, true},
		{Failover{Leader: "l"}, false},
		{Failover{Candidate: "c"}, false},
		{Failover{Leader: "l", Candidate: "c"}, false},
	} {
		if got := tt.f.IsEmpty(); got != tt.want {
			t.Errorf("%+v.IsEmpty() = %t, want %t", tt.f, got, tt.want)
		}
	}
}

func TestParseClusterConfig(t *testing.T) {
	t.Parallel()
	c := ParseClusterConfig("5", `{"ttl": 30, "loop_wait": 10}`, "")
	if c.Version != "5" || c.ModifyVersion != "5" {
		t.Errorf("versions = (%q, %q), want (5, 5)", c.Version, c.ModifyVersion)
	}
	if got, _ := ParseInt(c.Data["ttl"]); got != 30 {
		t.Errorf("Data[ttl] = %v", c.Data["ttl"])
	}
	c = ParseClusterConfig("5", `{"ttl": 30}`, "7")
	if c.ModifyVersion != "7" {
		t.Errorf("ModifyVersion = %q, want 7", c.ModifyVersion)
	}
	// Upstream doctest: ClusterConfig.from_node(1, '{') is not None; data is
	// empty and modify_version is 0 (the empty Version here).
	c = ParseClusterConfig("1", "{", "")
	if len(c.Data) != 0 || c.ModifyVersion != "" {
		t.Errorf("invalid JSON = (%v, %q), want empty data and empty ModifyVersion", c.Data, c.ModifyVersion)
	}
}

func TestParseSyncState(t *testing.T) {
	t.Parallel()
	// Upstream doctests.
	if !ParseSyncState("1", nil).IsEmpty() {
		t.Error("nil value should give empty sync state")
	}
	if !ParseSyncState("1", "{}").IsEmpty() {
		t.Error("'{}' should give empty sync state")
	}
	if !ParseSyncState("1", "{").IsEmpty() {
		t.Error("'{' should give empty sync state")
	}
	if !ParseSyncState("1", "[]").IsEmpty() {
		t.Error("'[]' should give empty sync state")
	}
	s := ParseSyncState("1", `{"leader": "leader"}`)
	if s.IsEmpty() || s.Leader != "leader" || s.Quorum != 0 {
		t.Errorf("ParseSyncState = %+v", s)
	}
	s = ParseSyncState("1", map[string]any{"leader": "leader"})
	if s.Leader != "leader" {
		t.Errorf("map value leader = %q", s.Leader)
	}

	s = ParseSyncState("2", `{"leader": "l", "sync_standby": "a, b", "quorum": 2}`)
	if s.Leader != "l" || s.SyncStandby != "a, b" || s.Quorum != 2 {
		t.Errorf("full sync state = %+v", s)
	}
	// quorum without a leader is dropped.
	s = ParseSyncState("2", `{"sync_standby": "a", "quorum": 2}`)
	if !s.IsEmpty() || s.Quorum != 0 {
		t.Errorf("leaderless sync state = %+v", s)
	}
	// An unparseable quorum makes the whole state empty (upstream int() raises).
	s = ParseSyncState("2", `{"leader": "l", "quorum": "abc"}`)
	if !s.IsEmpty() {
		t.Errorf("sync state with bad quorum = %+v, want empty", s)
	}
	// The version is preserved even for empty states.
	if got := ParseSyncState("9", "{").Version; got != "9" {
		t.Errorf("Version = %q, want 9", got)
	}
}

func TestSyncStateListsAndMatching(t *testing.T) {
	t.Parallel()
	s := SyncState{Version: "1", Leader: "foo", SyncStandby: "bar,zoo", Quorum: 0}
	if got := s.Voters(); !reflect.DeepEqual(got, []string{"bar", "zoo"}) {
		t.Errorf("Voters() = %v", got)
	}
	if got := s.Members(); !reflect.DeepEqual(got, []string{"foo", "bar", "zoo"}) {
		t.Errorf("Members() = %v", got)
	}
	// Upstream doctests for matches().
	if s.Matches("foo", false) {
		t.Error("Matches(foo) without checkLeader should be false")
	}
	if !s.Matches("fOo", true) {
		t.Error("Matches(fOo, checkLeader) should be true (case-insensitive)")
	}
	if !s.Matches("Bar", false) || !s.Matches("zoO", false) {
		t.Error("Matches should find standbys case-insensitively")
	}
	if s.Matches("baz", false) {
		t.Error("Matches(baz) should be false")
	}
	if s.Matches("", true) {
		t.Error("Matches(\"\") should be false")
	}
	if EmptySyncState("1").Matches("foo", true) {
		t.Error("empty sync state should match nothing")
	}
	if !s.LeaderMatches("FOO") {
		t.Error("LeaderMatches should be case-insensitive")
	}
	if s.LeaderMatches("bar") || s.LeaderMatches("") {
		t.Error("LeaderMatches should only match the leader")
	}
	// Empty entries in sync_standby are dropped.
	s = SyncState{Leader: "l", SyncStandby: " a, ,b,"}
	if got := s.Voters(); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Errorf("Voters() with gaps = %v", got)
	}
	if got := EmptySyncState("1").Voters(); len(got) != 0 {
		t.Errorf("empty state Voters() = %v", got)
	}
	if got := EmptySyncState("1").Members(); len(got) != 0 {
		t.Errorf("empty state Members() = %v", got)
	}
}

func TestParseTimelineHistory(t *testing.T) {
	t.Parallel()
	// Upstream doctest: a non-string value yields empty lines.
	h := ParseTimelineHistory("1", 2)
	if len(h.Lines) != 0 {
		t.Errorf("Lines = %v, want empty", h.Lines)
	}
	h = ParseTimelineHistory("1", "not json")
	if len(h.Lines) != 0 || h.Value != "not json" {
		t.Errorf("unparseable history = %+v", h)
	}
	h = ParseTimelineHistory("1", `[[1, 100, "reason"], [2, 200, "other"]]`)
	if len(h.Lines) != 2 {
		t.Errorf("Lines = %v", h.Lines)
	}
}

func TestParseStatus(t *testing.T) {
	t.Parallel()
	if s := ParseStatus(nil); !s.IsEmpty() {
		t.Errorf("nil status = %+v", s)
	}
	if s := ParseStatus("not json"); !s.IsEmpty() {
		t.Errorf("garbage status = %+v", s)
	}
	// Legacy format: a bare integer LSN.
	if s := ParseStatus("100"); s.LastLSN != 100 || s.Slots != nil || len(s.RetainSlots) != 0 {
		t.Errorf("legacy status = %+v", s)
	}
	if s := ParseStatus(100.0); s.LastLSN != 100 {
		t.Errorf("legacy float status = %+v", s)
	}
	s := ParseStatus(`{"optime": 12345, "slots": {"slot1": 100, "slot2": "200"}, "retain_slots": ["slot3"]}`)
	if s.LastLSN != 12345 {
		t.Errorf("LastLSN = %d", s.LastLSN)
	}
	// Slot values are sanitized with ParseInt semantics.
	if !reflect.DeepEqual(s.Slots, map[string]int64{"slot1": 100, "slot2": 200}) {
		t.Errorf("Slots = %v", s.Slots)
	}
	if !reflect.DeepEqual(s.RetainSlots, []string{"slot3"}) {
		t.Errorf("RetainSlots = %v", s.RetainSlots)
	}
	// optime may be a string; a bad optime becomes 0.
	if s := ParseStatus(`{"optime": "999"}`); s.LastLSN != 999 {
		t.Errorf("string optime = %d", s.LastLSN)
	}
	if s := ParseStatus(`{"optime": "abc"}`); s.LastLSN != 0 {
		t.Errorf("bad optime = %d, want 0", s.LastLSN)
	}
	// slots and retain_slots may themselves be JSON strings.
	s = ParseStatus(`{"optime": 1, "slots": "{\"s\": 5}", "retain_slots": "[\"r\"]"}`)
	if !reflect.DeepEqual(s.Slots, map[string]int64{"s": 5}) || !reflect.DeepEqual(s.RetainSlots, []string{"r"}) {
		t.Errorf("string-encoded slots = %+v", s)
	}
	// Invalid slots become nil, invalid retain_slots become empty.
	s = ParseStatus(`{"optime": 1, "slots": "garbage", "retain_slots": 42}`)
	if s.Slots != nil || len(s.RetainSlots) != 0 {
		t.Errorf("invalid slots = %+v", s)
	}
	// An empty slots object is not the same as an absent one.
	if s := ParseStatus(`{"slots": {}}`); s.IsEmpty() {
		t.Error("status with empty slots object should not be empty")
	}
}

func TestClusterBasics(t *testing.T) {
	t.Parallel()
	c := EmptyCluster()
	if !c.IsEmpty() {
		t.Error("EmptyCluster().IsEmpty() = false")
	}
	if !c.IsUnlocked() || c.LeaderName() != "" {
		t.Error("empty cluster should be unlocked without a leader name")
	}

	leader := Leader{Member: memberWithData(t, "leader1", `{"conn_url": "postgres://u@h1/db"}`)}
	c = Cluster{
		Leader:  &leader,
		Members: []Member{memberWithData(t, "node2", `{"state": "running"}`)},
		Status:  Status{LastLSN: 100, Slots: map[string]int64{"s1": 5}},
	}
	if c.IsEmpty() {
		t.Error("populated cluster should not be empty")
	}
	if got := c.LeaderName(); got != "leader1" {
		t.Errorf("LeaderName() = %q", got)
	}
	if c.IsUnlocked() {
		t.Error("cluster with leader should be locked")
	}
	if !c.HasMember("node2") || c.HasMember("leader1") {
		t.Error("HasMember should only find listed members")
	}
	if got := c.Slots(); !reflect.DeepEqual(got, map[string]int64{"s1": 5}) {
		t.Errorf("Slots() = %v", got)
	}

	// GetMember with and without leader fallback.
	if m, ok := c.GetMember("node2", false); !ok || m.Name != "node2" {
		t.Errorf("GetMember(node2) = (%v, %t)", m, ok)
	}
	if _, ok := c.GetMember("leader1", false); ok {
		t.Error("GetMember(leader1, no fallback) should not find the leader")
	}
	if m, ok := c.GetMember("leader1", true); !ok || m.Name != "leader1" {
		t.Errorf("GetMember(leader1, fallback) = (%v, %t)", m, ok)
	}
	// The fallback does not check the requested name: any unknown member
	// name resolves to the leader (upstream get_member behaviour).
	if m, ok := c.GetMember("ghost", true); !ok || m.Name != "leader1" {
		t.Errorf("GetMember(ghost, fallback) = (%v, %t), want leader1", m, ok)
	}
	if _, ok := c.GetMember("ghost", false); ok {
		t.Error("GetMember(ghost, no fallback) should fail")
	}

	// A cluster with an empty-but-present failsafe map is not empty
	// (upstream checks failsafe is None).
	c = Cluster{Failsafe: map[string]string{}}
	if c.IsEmpty() {
		t.Error("cluster with empty failsafe map should not be empty")
	}
}

func TestClusterGetCloneMember(t *testing.T) {
	t.Parallel()
	leader := Leader{Member: memberWithData(t, "leader1",
		`{"tags": {"clonefrom": true}, "conn_url": "postgres://u@h1/db", "state": "running"}`)}
	candidates := []Member{
		memberWithData(t, "node2", `{"tags": {"clonefrom": true}, "conn_url": "postgres://u@h2/db", "state": "running"}`),
		memberWithData(t, "node3", `{"tags": {"clonefrom": true}, "conn_url": "postgres://u@h3/db", "state": "running"}`),
		// Not running: excluded.
		memberWithData(t, "node4", `{"tags": {"clonefrom": true}, "conn_url": "postgres://u@h4/db", "state": "starting"}`),
		// No clonefrom tag: excluded.
		memberWithData(t, "node5", `{"conn_url": "postgres://u@h5/db", "state": "running"}`),
	}
	c := Cluster{Leader: &leader, Members: candidates}

	got := c.CloneCandidates("node2")
	if len(got) != 1 || got[0].Name != "node3" {
		t.Errorf("CloneCandidates(node2) = %v", got)
	}

	rnd := rand.New(rand.NewSource(1))
	m, ok := c.GetCloneMember("node2", rnd)
	if !ok || m.Name != "node3" {
		t.Errorf("GetCloneMember(node2) = (%v, %t), want node3", m, ok)
	}

	// Without candidates the leader is the fallback, even though it is
	// excluded as a candidate.
	c = Cluster{Leader: &leader, Members: []Member{candidates[2]}}
	m, ok = c.GetCloneMember("node2", rnd)
	if !ok || m.Name != "leader1" {
		t.Errorf("GetCloneMember fallback = (%v, %t), want leader1", m, ok)
	}

	// No candidates and no leader.
	c = Cluster{}
	if _, ok := c.GetCloneMember("node2", rnd); ok {
		t.Error("GetCloneMember without candidates and leader should fail")
	}
}

func TestClusterTimeline(t *testing.T) {
	t.Parallel()
	// Upstream doctests for Cluster.timeline.
	c := Cluster{}
	if got := c.Timeline(); got != 0 {
		t.Errorf("Timeline() without history = %d, want 0", got)
	}
	c = Cluster{History: &TimelineHistory{Version: "1", Value: "[]", Lines: [][]any{}}}
	if got := c.Timeline(); got != 1 {
		t.Errorf("Timeline() with empty history = %d, want 1", got)
	}
	c = Cluster{History: &TimelineHistory{Version: "1", Value: `[["a"]]`, Lines: [][]any{{"a"}}}}
	if got := c.Timeline(); got != 0 {
		t.Errorf("Timeline() with unparseable history = %d, want 0", got)
	}
	c = Cluster{History: &TimelineHistory{Version: "1", Value: `[["3", "2", "1"]]`, Lines: [][]any{{"3", "2", "1"}}}}
	if got := c.Timeline(); got != 4 {
		t.Errorf("Timeline() = %d, want 4", got)
	}
	// Lines win over the raw value, and numeric timelines work too.
	c = Cluster{History: &TimelineHistory{Version: "1", Value: "ignored", Lines: [][]any{{1, 100, "x"}, {7, 200, "y"}}}}
	if got := c.Timeline(); got != 8 {
		t.Errorf("Timeline() = %d, want 8", got)
	}
}

func TestClusterMinVersion(t *testing.T) {
	t.Parallel()
	c := Cluster{Members: []Member{
		memberWithData(t, "a", `{"version": "1.10.0"}`),
		memberWithData(t, "b", `{"version": "1.2.3"}`),
		memberWithData(t, "c", `{}`),
	}}
	if got := c.MinVersion(); !reflect.DeepEqual(got, []int{1, 2, 3}) {
		t.Errorf("MinVersion() = %v, want [1 2 3]", got)
	}
	c = Cluster{Members: []Member{memberWithData(t, "a", `{}`)}}
	if got := c.MinVersion(); got != nil {
		t.Errorf("MinVersion() without versions = %v, want nil", got)
	}
}
