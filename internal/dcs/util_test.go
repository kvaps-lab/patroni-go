package dcs

import (
	"strings"
	"testing"
)

// Expected values in this file were obtained by executing the corresponding
// functions of the upstream Patroni source (patroni/utils.py, MIT).

func TestParseInt(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		value any
		want  int64
		ok    bool
	}{
		{"decimal string", "1", 1, true},
		{"hex string", " 0x400 ", 1024, true},
		{"negative hex", "-0x1F", -31, true},
		{"octal string", "007", 7, true},
		{"zero", "0", 0, true},
		{"double zero", "00", 0, true},
		{"signed decimal", "  +42  ", 42, true},
		{"int", 50, 50, true},
		{"int zero", 0, 0, true},
		{"int64", int64(-3), -3, true},
		{"integral float", 1.0, 1, true},
		{"float rounds half to even down", 2.5, 2, true},
		{"float rounds half to even up", 3.5, 4, true},
		{"float string", "3.7", 4, true},
		{"half string rounds to even", "2.5", 2, true},
		{"scientific notation", "1e3", 1000, true},
		{"leading dot", ".5", 0, true},
		{"unit suffix not supported", "1MB", 0, false},
		{"unit suffix with space", "1000 ms", 0, false},
		{"octal-looking with trailing digit", "08", 0, false},
		{"octal with suffix", "-070d", 0, false},
		{"incomplete hex", "0x", 0, false},
		{"trailing dot", "5.", 0, false},
		{"binary notation unsupported", "0b101", 0, false},
		{"nonsense", "nonsense", 0, false},
		{"space separated letter", " d ", 0, false},
		{"empty string", "", 0, false},
		{"bool true", true, 0, false},
		{"bool false", false, 0, false},
		{"nil", nil, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := ParseInt(tt.value)
			if ok != tt.ok || got != tt.want {
				t.Errorf("ParseInt(%v) = (%d, %t), want (%d, %t)", tt.value, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestParseBool(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		value any
		want  bool
		ok    bool
	}{
		{"int one", 1, true, true},
		{"string off", "off", false, true},
		{"uppercase on", "ON", true, true},
		{"string zero", "0", false, true},
		{"bool true", true, true, true},
		{"bool false", false, false, true},
		{"yes", "yes", true, true},
		{"nonsense", "foo", false, false},
		// parse_bool() does not trim whitespace.
		{"padded yes", " yes ", false, false},
		// JSON numbers decode to float64 in Go; integral values render as
		// Python ints, so JSON 0 and 1 behave like Python parse_bool(0/1).
		{"JSON int zero", 0.0, false, true},
		{"JSON int one", 1.0, true, true},
		// A genuine non-integral float matches no recognized value.
		{"float one half", 0.5, false, false},
		{"nil", nil, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := ParseBool(tt.value)
			if ok != tt.ok || got != tt.want {
				t.Errorf("ParseBool(%v) = (%t, %t), want (%t, %t)", tt.value, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestSlotNameFromMemberName(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"simple", "patroni", "patroni"},
		{"dash", "node-1", "node_1"},
		{"dot", "node.1", "node_1"},
		{"hostname", "Host-1.Example.COM", "host_1_example_com"},
		{"underscore kept", "node_1", "node_1"},
		// ord('ö') == 246, encoded as u0246.
		{"unicode", "höst", "hu0246st"},
		// ord('😀') == 128512; the format width of 4 is a minimum.
		{"emoji", "n😀de", "nu128512de"},
		{"empty", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := SlotNameFromMemberName(tt.input); got != tt.want {
				t.Errorf("SlotNameFromMemberName(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestSlotNameFromMemberNameTruncation(t *testing.T) {
	t.Parallel()
	// Names are truncated to 63 characters after encoding.
	got := SlotNameFromMemberName(strings.Repeat("a", 70))
	if got != strings.Repeat("a", 63) {
		t.Errorf("long name truncated to %q (%d chars), want 63 'a's", got, len(got))
	}
	// Truncation may cut an encoded character short; upstream does the same.
	got = SlotNameFromMemberName(strings.Repeat("a", 61) + "ö")
	if want := strings.Repeat("a", 61) + "u0"; got != want {
		t.Errorf("truncated encoding = %q, want %q", got, want)
	}
}

func TestParseConnectionString(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		value    string
		wantConn string
		wantAPI  string
	}{
		{
			"with api url",
			"postgres://user:pass@host:5432/postgres?application_name=http://host:8008/patroni",
			"postgres://user:pass@host:5432/postgres",
			"http://host:8008/patroni",
		},
		{
			"without api url",
			"postgres://foo@bar/postgres",
			"postgres://foo@bar/postgres",
			"",
		},
		{
			// parse_qsl() drops blank values, so no api_url is found.
			"blank application_name",
			"postgres://foo@bar/postgres?application_name=",
			"postgres://foo@bar/postgres",
			"",
		},
		{
			// The first application_name occurrence wins.
			"multiple application_name",
			"postgres://foo@bar/postgres?a=1&application_name=http://x/y&application_name=http://z",
			"postgres://foo@bar/postgres",
			"http://x/y",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			conn, api := ParseConnectionString(tt.value)
			if conn != tt.wantConn || api != tt.wantAPI {
				t.Errorf("ParseConnectionString(%q) = (%q, %q), want (%q, %q)",
					tt.value, conn, api, tt.wantConn, tt.wantAPI)
			}
		})
	}
}

func TestPostgresURI(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		host string
		port any
		want string
	}{
		{"host and port", "example.com", 5432, "postgresql://example.com:5432"},
		{"string port", "example.com", "5433", "postgresql://example.com:5433"},
		{"no port", "example.com", nil, "postgresql://example.com"},
		{"zero port omitted", "example.com", 0, "postgresql://example.com"},
		{"ipv6 bracketed", "::1", 5432, "postgresql://[::1]:5432"},
		{"ipv6 already bracketed", "[::1]", 5432, "postgresql://[::1]:5432"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := postgresURI(tt.host, tt.port); got != tt.want {
				t.Errorf("postgresURI(%q, %v) = %q, want %q", tt.host, tt.port, got, tt.want)
			}
		})
	}
}

func TestTruthy(t *testing.T) {
	t.Parallel()
	truthyValues := []any{true, "x", 1, int64(-1), 0.5, map[string]any{"a": 1}, []any{1}, struct{}{}}
	falsyValues := []any{nil, false, "", 0, int64(0), 0.0, map[string]any{}, []any{}}
	for _, v := range truthyValues {
		if !truthy(v) {
			t.Errorf("truthy(%v) = false, want true", v)
		}
	}
	for _, v := range falsyValues {
		if truthy(v) {
			t.Errorf("truthy(%v) = true, want false", v)
		}
	}
}
