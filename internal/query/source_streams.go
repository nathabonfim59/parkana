// Pruning by the matchers that are not equalities: the finite set of streams
// a regexp can name, and complete label summaries no value of which matches.

package query

import (
	"regexp/syntax"
	"slices"
	"unicode"
	"unicode/utf8"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
)

const (
	// maxFiniteValues caps how many strings a regexp matcher may stand for
	// and still prune; a wider one prunes nothing.
	maxFiniteValues = 64
	// maxFiniteWork caps the bytes copied to build those strings, since the
	// pattern comes from the request and is expanded before any SQL runs.
	maxFiniteWork = 64 << 10
)

// deriveStreams returns the datasets (streams) that can hold rows ms matches,
// sorted and without duplicates, following the configured stream-label priority
// exactly as logs.Labels.StreamName does at ingest. An equality forces a label's
// value, and so does a regexp that stands for a finite set of values:
// service_name=~"a|b" names two streams.
//
// ok is false when the selector leaves the streams open. A priority label
// without such a matcher may be present with any value, naming another dataset:
// a job equality alone proves nothing while service_name has priority. A label
// forced to "" is absent or empty, so StreamName falls through to the next key;
// when every key is forced empty the dataset is the default stream. A value set
// that mixes "" with names decides nothing. The stream names a dataset and is
// never read back as a label.
//
// Like ingest, this trusts the priority to be the one the files were written
// with; docs/configuration.md says not to change it under stored data.
func deriveStreams(streamLabels []string, ms []plan.Matcher) (streams []string, ok bool) {
	for _, key := range streamLabels {
		values, finite := forcedValues(ms, key)
		if !finite {
			return nil, false
		}
		if !slices.Contains(values, "") {
			for _, v := range values {
				streams = append(streams, logs.SanitizeStream(v))
			}
			slices.Sort(streams)
			return slices.Compact(streams), true
		}
		if len(values) > 1 {
			return nil, false
		}
	}
	return []string{logs.DefaultStream}, true
}

// forcedValues returns a finite, non-empty set holding every value label name
// can have in a row that ms matches. An equality wins over a regexp.
func forcedValues(ms []plan.Matcher, name string) ([]string, bool) {
	if v, ok := equalValue(ms, name); ok {
		return []string{v}, true
	}
	for _, m := range ms {
		if m.Name != name || m.Type != plan.MatchRegexp {
			continue
		}
		if values, ok := finiteValues(m.Value); ok {
			return values, true
		}
	}
	return nil, false
}

// finiteValues returns every string the regexp matcher value pattern can
// match, when that is provably a small finite set. It parses the anchored
// pattern plan.NewMatcher compiles, not pattern alone: one like "a)|(b"
// escapes the anchors, and only the whole expression shows it.
func finiteValues(pattern string) ([]string, bool) {
	re, err := syntax.Parse("^(?:"+pattern+")$", syntax.Perl)
	if err != nil || re.Op != syntax.OpConcat || len(re.Sub) < 2 {
		return nil, false
	}
	last := len(re.Sub) - 1
	if re.Sub[0].Op != syntax.OpBeginText || re.Sub[last].Op != syntax.OpEndText {
		return nil, false
	}
	work := maxFiniteWork
	return expandConcat(re.Sub[1:last], &work)
}

// expandRegexp returns the strings re matches. It accepts only literals, small
// character classes, groups, concatenations and alternations; anything else,
// case folding included, is not finite. A class must be ASCII: Go has already
// folded or looked up the others in its own Unicode tables, which need not
// agree with those of DuckDB. U+FFFD is refused because it also
// matches invalid UTF-8 bytes, which are different label values. work is the
// number of bytes the expansion may still copy.
func expandRegexp(re *syntax.Regexp, work *int) ([]string, bool) {
	switch re.Op {
	case syntax.OpEmptyMatch:
		return []string{""}, true
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 || slices.Contains(re.Rune, utf8.RuneError) {
			return nil, false
		}
		return []string{string(re.Rune)}, true
	case syntax.OpCharClass:
		var values []string
		for pair := range slices.Chunk(re.Rune, 2) {
			lo, hi := pair[0], pair[1]
			if hi > unicode.MaxASCII || int(hi-lo)+1 > maxFiniteValues-len(values) {
				return nil, false
			}
			for r := lo; r <= hi; r++ {
				values = append(values, string(r))
			}
		}
		return values, len(values) > 0
	case syntax.OpCapture:
		return expandRegexp(re.Sub[0], work)
	case syntax.OpConcat:
		return expandConcat(re.Sub, work)
	case syntax.OpAlternate:
		var values []string
		for _, sub := range re.Sub {
			v, ok := expandRegexp(sub, work)
			if !ok || len(values)+len(v) > maxFiniteValues {
				return nil, false
			}
			values = append(values, v...)
		}
		return values, true
	}
	return nil, false
}

// expandConcat returns every concatenation of one string per expression.
func expandConcat(subs []*syntax.Regexp, work *int) ([]string, bool) {
	values := []string{""}
	for _, sub := range subs {
		tails, ok := expandRegexp(sub, work)
		if !ok || len(values)*len(tails) > maxFiniteValues {
			return nil, false
		}
		next := make([]string, 0, len(values)*len(tails))
		for _, head := range values {
			for _, tail := range tails {
				if *work -= len(head) + len(tail); *work < 0 {
					return nil, false
				}
				next = append(next, head+tail)
			}
		}
		values = next
	}
	return values, true
}

// summaryRule is a matcher other than an equality in the form that decides label
// summaries: values in set are accepted, or with negate the only ones rejected.
type summaryRule struct {
	name   string
	set    []string
	negate bool
}

// accepts reports whether the matcher accepts label value v.
func (r summaryRule) accepts(v string) bool { return slices.Contains(r.set, v) != r.negate }

// summaryRules returns the rules of ms, built once per query because it expands
// regexps. Equalities are left to catalog.Filter.Matches.
//
// A regexp only counts when it stands for a finite set of literal values. The
// rows are matched by DuckDB's RE2, whose Unicode tables differ from Go's, so
// deciding any other regexp here could drop a row that DuckDB would return.
func summaryRules(ms []plan.Matcher) []summaryRule {
	var rules []summaryRule
	for _, m := range ms {
		switch m.Type {
		case plan.MatchNotEqual:
			rules = append(rules, summaryRule{name: m.Name, set: []string{m.Value}, negate: true})
		case plan.MatchRegexp, plan.MatchNotRegexp:
			if set, ok := finiteValues(m.Value); ok {
				rules = append(rules, summaryRule{name: m.Name, set: set, negate: m.Type == plan.MatchNotRegexp})
			}
		}
	}
	return rules
}

// labelsExclude reports whether f's complete label summary proves that no row
// of f satisfies some rule: the summary lists every effective value of the
// label, "" for rows without it, and the rule accepts none of them. Incomplete
// summaries and labels without an entry prove nothing.
func labelsExclude(f catalog.File, rules []summaryRule) bool {
	return f.LabelsComplete && slices.ContainsFunc(rules, func(r summaryRule) bool {
		values := f.LabelValues[r.name]
		return len(values) > 0 && !slices.ContainsFunc(values, r.accepts)
	})
}
