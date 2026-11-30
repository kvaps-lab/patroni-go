package dcs

import (
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Regular expressions matching numeric prefixes, ported from patroni/utils.py.
// They mirror the strtol(3)/strtod(3) parsing PostgreSQL uses for its
// configuration values.
var (
	hexRe = regexp.MustCompile(`^[-+]?0x[0-9a-fA-F]+`)
	octRe = regexp.MustCompile(`^[-+]?0[0-7]*`)
	decRe = regexp.MustCompile(`^[-+]?(0|[1-9][0-9]*)`)
	dblRe = regexp.MustCompile(`^[-+]?[0-9]*\.?[0-9]+([eE][-+]?[0-9]+)?`)
)

// strtol extracts a long integer prefix from s, mirroring Patroni's strtol()
// (an equivalent of strtol(3) with base 0). It returns the parsed value, the
// remaining string and whether a number was found. Hexadecimal (0x), octal
// (leading 0) and decimal notations are recognized, in this order.
func strtol(s string) (val int64, rest string, ok bool) {
	s = strings.TrimSpace(s)
	for _, re := range []*regexp.Regexp{hexRe, octRe, decRe} {
		if m := re.FindString(s); m != "" {
			v, err := strconv.ParseInt(m, 0, 64)
			if err != nil {
				return 0, s, false
			}
			return v, s[len(m):], true
		}
	}
	return 0, s, false
}

// strtod extracts a floating point prefix from s, mirroring Patroni's strtod()
// (an equivalent of strtod(3)). It returns the parsed value, the remaining
// string and whether a number was found.
func strtod(s string) (val float64, rest string, ok bool) {
	s = strings.TrimSpace(s)
	if m := dblRe.FindString(s); m != "" {
		v, err := strconv.ParseFloat(m, 64)
		if err != nil {
			return 0, s, false
		}
		return v, s[len(m):], true
	}
	return 0, s, false
}

// ParseInt parses value as an integer, mirroring Patroni's parse_int() called
// without a base unit: decimal, octal (leading 0) and hexadecimal (0x) strings
// are accepted, floats and float strings are rounded half to even (Python's
// round()). A value carrying a unit suffix yields false, because no base unit
// conversion is supported here.
func ParseInt(value any) (int64, bool) {
	switch v := value.(type) {
	case nil, bool:
		// Python str(None)/str(True) never parse as numbers.
		return 0, false
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint:
		return int64(v), true
	case uint8:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		if v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case float32:
		return roundHalfEven(float64(v))
	case float64:
		return roundHalfEven(v)
	case string:
		return parseIntString(v)
	default:
		return 0, false
	}
}

func parseIntString(s string) (int64, bool) {
	ival, unit, isInt := strtol(s)
	var fval float64
	isFloat := false
	// Mirrors parse_int(): fall back to strtod() when strtol() found no
	// number but the remainder starts with a dot, or the remainder starts
	// with '.', 'e' or 'E'.
	if (!isInt && strings.HasPrefix(unit, ".")) ||
		(unit != "" && (unit[0] == '.' || unit[0] == 'e' || unit[0] == 'E')) {
		fval, unit, isFloat = strtod(s)
		isInt = false
	}
	if !isInt && !isFloat {
		return 0, false
	}
	if strings.TrimSpace(unit) != "" {
		// A unit suffix needs conversion to a base unit; upstream
		// parse_int() without a base unit gives up as well.
		return 0, false
	}
	if isFloat {
		return roundHalfEven(fval)
	}
	return ival, true
}

// roundHalfEven converts f to int64 with Python's round() semantics (round
// half to even). Values that do not fit into int64 yield false, where Python
// would return an arbitrarily large integer.
func roundHalfEven(f float64) (int64, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	r := math.RoundToEven(f)
	const maxInt64F = float64(1 << 63)
	if r >= maxInt64F || r < -maxInt64F {
		return 0, false
	}
	return int64(r), true
}

// pyInt converts value the way Python's int() does: strings are parsed as
// decimal integers with surrounding whitespace tolerated, floats are truncated
// toward zero and booleans map to 0/1.
func pyInt(value any) (int64, bool) {
	switch v := value.(type) {
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	case int:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, false
		}
		t := math.Trunc(v)
		const maxInt64F = float64(1 << 63)
		if t >= maxInt64F || t < -maxInt64F {
			return 0, false
		}
		return int64(t), true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

// ParseBool parses value as a boolean, mirroring Patroni's parse_bool(): the
// string representation of value is compared case-insensitively (without
// trimming) against 'on', 'true', 'yes', '1' (true) and 'off', 'false', 'no',
// '0' (false). Anything else is not parseable.
func ParseBool(value any) (val bool, ok bool) {
	switch strings.ToLower(pyString(value)) {
	case "on", "true", "yes", "1":
		return true, true
	case "off", "false", "no", "0":
		return false, true
	}
	return false, false
}

// pyString renders value the way Python's str() would. JSON integers decoded
// into float64 are rendered as integers, matching what Python's json module
// produces for the same documents.
func pyString(value any) string {
	switch v := value.(type) {
	case nil:
		return "None"
	case string:
		return v
	case bool:
		if v {
			return "True"
		}
		return "False"
	case int:
		return strconv.Itoa(v)
	case int8:
		return strconv.FormatInt(int64(v), 10)
	case int16:
		return strconv.FormatInt(int64(v), 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint:
		return strconv.FormatUint(uint64(v), 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case float32:
		return pyFloatString(float64(v))
	case float64:
		return pyFloatString(v)
	default:
		return fmt.Sprint(v)
	}
}

func pyFloatString(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		// Python renders a float 1.0 as '1.0', but Patroni's DCS data
		// holds JSON integers, which Python renders as '1'.
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// truthy reports the Python truthiness of value.
func truthy(value any) bool {
	switch v := value.(type) {
	case nil:
		return false
	case bool:
		return v
	case string:
		return v != ""
	case int:
		return v != 0
	case int64:
		return v != 0
	case float64:
		return v != 0
	case map[string]any:
		return len(v) > 0
	case []any:
		return len(v) > 0
	case []string:
		return len(v) > 0
	default:
		return true
	}
}

// SlotNameFromMemberName translates a member name to a valid PostgreSQL
// replication slot name, mirroring Patroni's slot_name_from_member_name():
// the name is lowercased, dashes and dots become underscores, any other
// character outside [a-z0-9_] is encoded as 'u' followed by its zero-padded
// decimal code point, and the result is truncated to 63 characters.
func SlotNameFromMemberName(memberName string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(memberName) {
		switch {
		case r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_':
			b.WriteRune(r)
		case r == '-' || r == '.':
			b.WriteByte('_')
		default:
			fmt.Fprintf(&b, "u%04d", r)
		}
	}
	s := b.String()
	if utf8.RuneCountInString(s) > 63 {
		s = string([]rune(s)[:63])
	}
	return s
}

// ParseConnectionString splits a connection string stored in the DCS into the
// plain connection URL and the Patroni REST API URL, mirroring Patroni's
// parse_connection_string(). The API URL is carried in the application_name
// query parameter; the first occurrence wins and empty values are dropped.
func ParseConnectionString(value string) (connURL, apiURL string) {
	u, err := url.Parse(value)
	if err != nil {
		return value, ""
	}
	apiURL = u.Query().Get("application_name")
	u.RawQuery = ""
	u.ForceQuery = false
	return u.String(), apiURL
}

// postgresURI builds a connection URL from host and port the way Patroni's
// uri('postgresql', (host, port)) does: IPv6 hosts get square brackets and a
// missing or empty port is omitted.
func postgresURI(host string, port any) string {
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") && !strings.HasSuffix(host, "]") {
		host = "[" + host + "]"
	}
	return "postgresql://" + host + portSuffix(port)
}

func portSuffix(port any) string {
	if !truthy(port) {
		return ""
	}
	return ":" + pyString(port)
}
