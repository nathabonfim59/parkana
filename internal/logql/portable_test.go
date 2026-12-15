package logql

import "testing"

func TestPortableRegexp(t *testing.T) {
	for pattern, want := range map[string]bool{
		".+":                  true,
		"error|fatal":         true,
		"(?i)error":           true,
		"(?i:time)out":        true,
		"ação":                true,
		`\x{1C89}`:            true, // no folding
		`(?i)\d+ms`:           true,
		"(?i)ação":            false,
		"(?s-i)ação":          false, // refused although portable
		"(?i)\\x{1C89}":       false,
		`(?i)\101`:            false,
		`\pL+`:                false,
		`[^\P{Lu}]`:           false,
		`(?P<id>[0-9]+) ação`: true,
	} {
		if got := portableRegexp(pattern); got != want {
			t.Errorf("portableRegexp(%q) = %v, want %v", pattern, got, want)
		}
	}
}
