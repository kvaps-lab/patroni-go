package dcs

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Version is the opaque modification version of a key in the DCS. Its format
// is implementation specific (a resource version for Kubernetes, a modified
// index for etcd); the empty string means "no version".
type Version string

// Session is an opaque session or lease identifier of a key in the DCS; the
// empty string means "no session".
type Session string

// Member represents a single member of the PostgreSQL cluster as stored in
// the DCS. Data holds the arbitrary JSON object published by the member,
// including conn_url, api_url, xlog_location, state, role and tags.
// Ported from Patroni's Member.
type Member struct {
	Version Version
	Name    string
	Session Session
	Data    map[string]any
}

// ParseMember builds a Member from a serialized value found in the DCS,
// mirroring Patroni's Member.from_node(): the value is either a JSON object
// or a legacy postgres:// connection URL carrying the REST API URL in the
// application_name query parameter. Unparseable values yield empty Data.
func ParseMember(version Version, name string, session Session, value string) Member {
	var data map[string]any
	if strings.HasPrefix(value, "postgres") {
		connURL, apiURL := ParseConnectionString(value)
		data = map[string]any{"conn_url": connURL, "api_url": apiURL}
	} else if err := json.Unmarshal([]byte(value), &data); err != nil || data == nil {
		data = map[string]any{}
	}
	return Member{Version: version, Name: name, Session: session, Data: data}
}

// ConnURL returns the connection URL of the member: the conn_url value from
// Data, or a URL constructed from conn_kwargs, or "" when neither is usable.
func (m Member) ConnURL() string {
	if v, ok := m.Data["conn_url"].(string); ok && v != "" {
		return v
	}
	if kw, ok := m.Data["conn_kwargs"].(map[string]any); ok && len(kw) > 0 {
		host, _ := kw["host"].(string)
		port, ok := kw["port"]
		if !ok {
			port = 5432
		}
		return postgresURI(host, port)
	}
	return ""
}

// ConnKwargs returns keyword arguments for connecting to this member's
// PostgreSQL, mirroring Patroni's Member.conn_kwargs(): either the conn_kwargs
// from Data merged over host/port/dbname defaults, or values parsed from
// conn_url. auth entries are merged last; options and connect_timeout are
// skipped to prevent injection, nil values are dropped and username is
// renamed to user.
func (m Member) ConnKwargs(auth map[string]any) map[string]any {
	ret := map[string]any{"host": nil, "port": nil, "dbname": nil}
	if kw, ok := m.Data["conn_kwargs"].(map[string]any); ok && len(kw) > 0 {
		for k, v := range kw {
			ret[k] = v
		}
	} else {
		connURL := m.ConnURL()
		if connURL == "" {
			// An invalid conn_url makes the authentication
			// parameters irrelevant.
			return map[string]any{}
		}
		if u, err := url.Parse(connURL); err == nil {
			ret["host"] = strings.ToLower(u.Hostname())
			port := 5432
			if p := u.Port(); p != "" {
				if n, err := strconv.Atoi(p); err == nil {
					port = n
				}
			}
			ret["port"] = port
			ret["dbname"] = strings.TrimPrefix(u.Path, "/")
		}
	}
	for k, v := range auth {
		if k == "options" || k == "connect_timeout" || v == nil {
			continue
		}
		ret[k] = v
	}
	if username, ok := auth["username"]; ok && username != nil {
		delete(ret, "username")
		ret["user"] = username
	}
	return ret
}

// APIURL returns the REST API URL of the member's Patroni instance, or "".
func (m Member) APIURL() string {
	v, _ := m.Data["api_url"].(string)
	return v
}

// EndpointURL returns the member's REST API URL with the path replaced by
// endpoint, mirroring Patroni's Member.get_endpoint_url().
func (m Member) EndpointURL(endpoint string) string {
	apiURL := m.APIURL()
	if endpoint == "" {
		return apiURL
	}
	u, err := url.Parse(apiURL)
	if err != nil {
		return apiURL
	}
	u.Path = endpoint
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

// Tags returns the tags of the member, or empty Tags when not set.
func (m Member) Tags() Tags {
	if t, ok := m.Data["tags"].(map[string]any); ok {
		return Tags(t)
	}
	return Tags{}
}

// CloneFrom reports whether the member may be used as a clone source: the
// clonefrom tag is truthy and a connection URL is defined.
func (m Member) CloneFrom() bool {
	return m.Tags().Clonefrom() && m.ConnURL() != ""
}

// State returns the state value the member published, or "unknown".
func (m Member) State() string {
	if s, ok := m.Data["state"].(string); ok {
		return s
	}
	return "unknown"
}

// IsRunning reports whether the member state is "running"
// (PostgresqlState.RUNNING in Patroni).
func (m Member) IsRunning() bool {
	return m.State() == "running"
}

// PatroniVersion returns the parsed Patroni version of the member, e.g.
// [1 2 3], or nil when absent or unparseable.
func (m Member) PatroniVersion() []int {
	v, _ := m.Data["version"].(string)
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ".")
	version := make([]int, len(parts))
	for i, p := range parts {
		n, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil {
			return nil
		}
		version[i] = n
	}
	return version
}

// LSN returns the last known WAL location of the member in bytes, or 0 when
// unknown (callers in Patroni use `member.lsn or 0`).
func (m Member) LSN() int64 {
	v, _ := ParseInt(m.Data["xlog_location"])
	return v
}

// ReceiveLSN returns the last received WAL location of the member in bytes,
// or 0 when unknown.
func (m Member) ReceiveLSN() int64 {
	v, _ := ParseInt(m.Data["receive_lsn"])
	return v
}

// ReplayLSN returns the last replayed WAL location of the member in bytes,
// or 0 when unknown.
func (m Member) ReplayLSN() int64 {
	v, _ := ParseInt(m.Data["replay_lsn"])
	return v
}

// CompareVersions compares two parsed Patroni versions element-wise, the way
// Python compares tuples: it returns a negative number when a < b, zero when
// equal and a positive number when a > b. A shorter version that is a prefix
// of the longer one is smaller.
func CompareVersions(a, b []int) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

// Leader represents the leader key of the cluster: the lock metadata plus the
// Member object of the current leader. Ported from Patroni's Leader.
type Leader struct {
	Version Version
	Session Session
	Member  Member
}

// Name returns the leader member name.
func (l Leader) Name() string {
	return l.Member.Name
}

// ConnURL returns the connection URL of the leader member.
func (l Leader) ConnURL() string {
	return l.Member.ConnURL()
}

// ConnKwargs returns the connection keyword arguments of the leader member.
func (l Leader) ConnKwargs(auth map[string]any) map[string]any {
	return l.Member.ConnKwargs(auth)
}

// Timeline returns the timeline stored in the leader's member data.
func (l Leader) Timeline() (int64, bool) {
	v, ok := l.Member.Data["timeline"]
	if !ok {
		return 0, false
	}
	return ParseInt(v)
}

// CheckpointAfterPromote reports whether a checkpoint has occurred on the
// leader after promotion. It returns nil for Patroni versions up to and
// including 1.5.6 (which never exposed checkpoint_after_promote: false),
// false for non-primary roles or when the key is present, and true for a
// primary/master without the key. Ported from Leader.checkpoint_after_promote.
func (l Leader) CheckpointAfterPromote() *bool {
	version := l.Member.PatroniVersion()
	if version == nil || CompareVersions(version, []int{1, 5, 6}) <= 0 {
		return nil
	}
	role, _ := l.Member.Data["role"].(string)
	_, hasKey := l.Member.Data["checkpoint_after_promote"]
	result := (role == "primary" || role == "master") && !hasKey
	return &result
}

// Failover represents the /failover key: configuration for a manual
// failover or switchover. Ported from Patroni's Failover.
type Failover struct {
	Version     Version
	Leader      string
	Candidate   string
	ScheduledAt *time.Time
}

// IsEmpty reports whether neither leader nor candidate is set; it is the
// equivalent of len(failover) == 0 in Patroni.
func (f Failover) IsEmpty() bool {
	return f.Leader == "" && f.Candidate == ""
}

// scheduledAtFormats are the layouts accepted for the scheduled_at field.
// Upstream uses dateutil.parser.parse, which accepts a wider range of inputs;
// these cover the ISO 8601 formats Patroni itself produces.
var scheduledAtFormats = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

// ParseFailover parses a /failover key value, mirroring Failover.from_node().
// The value may be a JSON object (or an already-decoded map), a legacy
// colon-separated "leader:candidate" string, or empty. A JSON value that is
// not an object yields an empty Failover. An unparseable scheduled_at is an
// error, like the exception dateutil raises upstream.
func ParseFailover(version Version, value any) (Failover, error) {
	var data map[string]any
	switch v := value.(type) {
	case map[string]any:
		data = v
	case string:
		if v == "" {
			break
		}
		var parsed any
		if err := json.Unmarshal([]byte(v), &parsed); err != nil {
			// Not JSON: the legacy "leader:candidate" format.
			parts := strings.Split(v, ":")
			for i := range parts {
				parts[i] = strings.TrimSpace(parts[i])
			}
			f := Failover{Version: version, Leader: parts[0]}
			if len(parts) > 1 {
				f.Candidate = parts[1]
			}
			return f, nil
		}
		data, _ = parsed.(map[string]any)
	}
	f := Failover{Version: version}
	if data == nil {
		return f, nil
	}
	f.Leader, _ = data["leader"].(string)
	f.Candidate, _ = data["member"].(string)
	if sa, ok := data["scheduled_at"]; ok && truthy(sa) {
		s, ok := sa.(string)
		if !ok {
			return f, fmt.Errorf("invalid scheduled_at value %v", sa)
		}
		for _, format := range scheduledAtFormats {
			if t, err := time.Parse(format, s); err == nil {
				f.ScheduledAt = &t
				break
			}
		}
		if f.ScheduledAt == nil {
			return f, fmt.Errorf("cannot parse scheduled_at %q", s)
		}
	}
	return f, nil
}

// ClusterConfig represents the /config key: the global dynamic configuration
// of the cluster. Ported from Patroni's ClusterConfig.
type ClusterConfig struct {
	Version       Version
	Data          map[string]any
	ModifyVersion Version
}

// ParseClusterConfig parses a /config key value, mirroring
// ClusterConfig.from_node(): unparseable values yield empty Data and an empty
// ModifyVersion; a missing modifyVersion defaults to version.
func ParseClusterConfig(version Version, value string, modifyVersion Version) ClusterConfig {
	var data map[string]any
	if err := json.Unmarshal([]byte(value), &data); err != nil || data == nil {
		return ClusterConfig{Version: version, Data: map[string]any{}, ModifyVersion: ""}
	}
	if modifyVersion == "" {
		modifyVersion = version
	}
	return ClusterConfig{Version: version, Data: data, ModifyVersion: modifyVersion}
}

// SyncState represents the /sync key: the last observed synchronous
// replication state. Ported from Patroni's SyncState.
type SyncState struct {
	Version     Version
	Leader      string
	SyncStandby string
	Quorum      int
}

// EmptySyncState returns a SyncState without a leader, mirroring
// SyncState.empty().
func EmptySyncState(version Version) SyncState {
	return SyncState{Version: version}
}

// ParseSyncState parses a /sync key value, mirroring SyncState.from_node():
// anything that is not a JSON object yields an empty SyncState, and an
// unparseable quorum does too (upstream int() raises inside the same
// try/except).
func ParseSyncState(version Version, value any) SyncState {
	var data map[string]any
	switch v := value.(type) {
	case string:
		if v == "" {
			return EmptySyncState(version)
		}
		if err := json.Unmarshal([]byte(v), &data); err != nil {
			return EmptySyncState(version)
		}
	case map[string]any:
		data = v
	default:
		return EmptySyncState(version)
	}
	if data == nil {
		return EmptySyncState(version)
	}
	leader, _ := data["leader"].(string)
	quorum := 0
	if leader != "" {
		if q, ok := data["quorum"]; ok && truthy(q) {
			n, ok := pyInt(q)
			if !ok {
				return EmptySyncState(version)
			}
			quorum = int(n)
		}
	}
	syncStandby, _ := data["sync_standby"].(string)
	return SyncState{Version: version, Leader: leader, SyncStandby: syncStandby, Quorum: quorum}
}

// IsEmpty reports whether the /sync key is not valid (has no leader).
func (s SyncState) IsEmpty() bool {
	return s.Leader == ""
}

// splitAndTrim splits a comma separated string into non-empty trimmed parts,
// mirroring SyncState._str_to_list().
func splitAndTrim(value string) []string {
	ret := []string{}
	for _, p := range strings.Split(value, ",") {
		if p = strings.TrimSpace(p); p != "" {
			ret = append(ret, p)
		}
	}
	return ret
}

// Voters returns the synchronous standby names as a list, or an empty list
// when the state is empty or no standbys are set.
func (s SyncState) Voters() []string {
	if s.IsEmpty() || s.SyncStandby == "" {
		return []string{}
	}
	return splitAndTrim(s.SyncStandby)
}

// Members returns the leader and the synchronous standbys as a list, or an
// empty list when the state is empty.
func (s SyncState) Members() []string {
	if s.Leader == "" {
		return []string{}
	}
	return append([]string{s.Leader}, s.Voters()...)
}

// Matches reports whether name is present in the sync state. The comparison
// is case-insensitive, like PostgreSQL's synchronous_standby_names matching.
// The leader is only searched when checkLeader is true.
func (s SyncState) Matches(name string, checkLeader bool) bool {
	if name == "" || s.IsEmpty() {
		return false
	}
	search := s.SyncStandby
	if checkLeader {
		search += "," + s.Leader
	}
	name = strings.ToLower(name)
	for _, v := range splitAndTrim(strings.ToLower(search)) {
		if v == name {
			return true
		}
	}
	return false
}

// LeaderMatches reports whether name matches the leader of the sync state,
// case-insensitively.
func (s SyncState) LeaderMatches(name string) bool {
	return name != "" && !s.IsEmpty() && strings.EqualFold(name, s.Leader)
}

// TimelineHistory represents the /history key: the parsed content of a
// PostgreSQL timeline history file. Ported from Patroni's TimelineHistory.
type TimelineHistory struct {
	Version Version
	Value   string
	Lines   [][]any
}

// ParseTimelineHistory parses a /history key value, mirroring
// TimelineHistory.from_node(): values that do not decode to a JSON list yield
// empty Lines.
func ParseTimelineHistory(version Version, value any) TimelineHistory {
	h := TimelineHistory{Version: version, Lines: [][]any{}}
	s, ok := value.(string)
	if !ok {
		return h
	}
	h.Value = s
	var lines [][]any
	if err := json.Unmarshal([]byte(s), &lines); err != nil || lines == nil {
		return h
	}
	h.Lines = lines
	return h
}

// Status represents the /status key: the last known leader LSN and the state
// of permanent replication slots. Ported from Patroni's Status. Slots values
// are sanitized with ParseInt at parse time (upstream does it lazily in
// Cluster.slots); a nil Slots map means the key held no usable slots object.
type Status struct {
	LastLSN     int64
	Slots       map[string]int64
	RetainSlots []string
}

// IsEmpty reports whether all attributes of the status are unpopulated.
func (s Status) IsEmpty() bool {
	return s.LastLSN == 0 && s.Slots == nil && len(s.RetainSlots) == 0
}

// ParseStatus parses a /status key value, mirroring Status.from_node(): a
// bare integer is the legacy format holding only the last LSN, anything that
// is not a JSON object yields an empty Status.
func ParseStatus(value any) Status {
	if s, ok := value.(string); ok {
		var parsed any
		if err := json.Unmarshal([]byte(s), &parsed); err != nil {
			return Status{}
		}
		value = parsed
	}
	switch v := value.(type) {
	case float64:
		// Legacy format: a bare LSN. JSON numbers arrive as float64.
		if n, ok := pyInt(v); ok && float64(n) == v {
			return Status{LastLSN: n}
		}
		return Status{}
	case int:
		return Status{LastLSN: int64(v)}
	case int64:
		return Status{LastLSN: v}
	case map[string]any:
		return statusFromMap(v)
	default:
		return Status{}
	}
}

func statusFromMap(m map[string]any) Status {
	lastLSN, _ := pyInt(m["optime"])
	return Status{
		LastLSN:     lastLSN,
		Slots:       parseSlotsValue(m["slots"]),
		RetainSlots: parseRetainSlotsValue(m["retain_slots"]),
	}
}

func parseSlotsValue(value any) map[string]int64 {
	if s, ok := value.(string); ok {
		var parsed any
		if err := json.Unmarshal([]byte(s), &parsed); err != nil {
			return nil
		}
		value = parsed
	}
	m, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	slots := make(map[string]int64, len(m))
	for k, v := range m {
		n, _ := ParseInt(v)
		slots[k] = n
	}
	return slots
}

func parseRetainSlotsValue(value any) []string {
	if s, ok := value.(string); ok {
		var parsed any
		if err := json.Unmarshal([]byte(s), &parsed); err != nil {
			return nil
		}
		value = parsed
	}
	list, ok := value.([]any)
	if !ok {
		return nil
	}
	ret := make([]string, 0, len(list))
	for _, item := range list {
		if s, ok := item.(string); ok {
			ret = append(ret, s)
		}
	}
	return ret
}

// Cluster represents the whole PostgreSQL cluster state as stored in the
// DCS. Ported from Patroni's Cluster. The Workers field is reserved for MPP
// clusters, which are not supported yet.
type Cluster struct {
	Initialize *string
	Config     *ClusterConfig
	Leader     *Leader
	Status     Status
	Members    []Member
	Failover   *Failover
	Sync       SyncState
	History    *TimelineHistory
	Failsafe   map[string]string
	Workers    map[int]Cluster
}

// EmptyCluster returns an empty Cluster, mirroring Cluster.empty().
func EmptyCluster() Cluster {
	return Cluster{Workers: map[int]Cluster{}}
}

// IsEmpty reports whether all attributes of the cluster are unpopulated.
func (c Cluster) IsEmpty() bool {
	return c.Initialize == nil && c.Config == nil && c.Leader == nil &&
		c.Status.IsEmpty() && len(c.Members) == 0 && c.Failover == nil &&
		c.Sync.Version == "" && c.History == nil && c.Failsafe == nil &&
		len(c.Workers) == 0
}

// Slots returns the state of permanent replication slots on the primary in
// the format {"slot_name": lsn}.
func (c Cluster) Slots() map[string]int64 {
	slots := make(map[string]int64, len(c.Status.Slots))
	for k, v := range c.Status.Slots {
		slots[k] = v
	}
	return slots
}

// LeaderName returns the name of the leader, or "" when there is none.
func (c Cluster) LeaderName() string {
	if c.Leader == nil {
		return ""
	}
	return c.Leader.Name()
}

// IsUnlocked reports whether the cluster has no leader.
func (c Cluster) IsUnlocked() bool {
	return c.LeaderName() == ""
}

// HasMember reports whether a member with the given name is present.
func (c Cluster) HasMember(name string) bool {
	for _, m := range c.Members {
		if m.Name == name {
			return true
		}
	}
	return false
}

// GetMember returns the member with the given name; when fallbackToLeader is
// true and no member matches, the leader's member is returned instead.
func (c Cluster) GetMember(name string, fallbackToLeader bool) (Member, bool) {
	for _, m := range c.Members {
		if m.Name == name {
			return m, true
		}
	}
	if fallbackToLeader && c.Leader != nil {
		return c.Leader.Member, true
	}
	return Member{}, false
}

// CloneCandidates returns the running members that are tagged clonefrom and
// may serve as a clone source, excluding the given name and the leader.
func (c Cluster) CloneCandidates(excludeName string) []Member {
	exclude := map[string]bool{excludeName: true}
	if c.Leader != nil {
		exclude[c.Leader.Name()] = true
	}
	var candidates []Member
	for _, m := range c.Members {
		if m.CloneFrom() && m.IsRunning() && !exclude[m.Name] {
			candidates = append(candidates, m)
		}
	}
	return candidates
}

// GetCloneMember returns a random candidate to use as a clone source, falling
// back to the leader when there are no candidates. rnd provides the random
// selection and must not be nil when candidates exist.
func (c Cluster) GetCloneMember(excludeName string, rnd *rand.Rand) (Member, bool) {
	if candidates := c.CloneCandidates(excludeName); len(candidates) > 0 {
		return candidates[rnd.Intn(len(candidates))], true
	}
	if c.Leader != nil {
		return c.Leader.Member, true
	}
	return Member{}, false
}

// Timeline returns the cluster timeline derived from the recorded history:
// the last history line's timeline number plus one, 1 for an explicitly empty
// history, and 0 when there is no history or it cannot be parsed.
func (c Cluster) Timeline() int {
	if c.History != nil {
		if len(c.History.Lines) > 0 {
			last := c.History.Lines[len(c.History.Lines)-1]
			if len(last) > 0 {
				if n, ok := pyInt(last[0]); ok {
					return int(n) + 1
				}
			}
			return 0
		}
		if c.History.Value == "[]" {
			return 1
		}
	}
	return 0
}

// MinVersion returns the lowest Patroni version found among the cluster
// members, or nil when no member reports one.
func (c Cluster) MinVersion() []int {
	var minVersion []int
	for _, m := range c.Members {
		v := m.PatroniVersion()
		if v == nil {
			continue
		}
		if minVersion == nil || CompareVersions(v, minVersion) < 0 {
			minVersion = v
		}
	}
	return minVersion
}
