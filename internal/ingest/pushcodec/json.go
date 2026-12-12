package pushcodec

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/nathabonfim59/parkana/internal/logs"
)

// jsonOutPush/jsonOutStream are the marshal-side shapes; plain string values
// suffice here.
type jsonOutPush struct {
	Streams []jsonOutStream `json:"streams"`
}

type jsonOutStream struct {
	Stream map[string]string  `json:"stream"`
	Values [][]jsontext.Value `json:"values"`
}

// Bounds of a timestamp encodable as int64 nanoseconds (1678..2262).
var (
	jsonTSMin = time.Unix(0, math.MinInt64).UTC()
	jsonTSMax = time.Unix(0, math.MaxInt64).UTC()
)

type jsonPushDecoder struct {
	reader bytes.Reader
	dec    *jsontext.Decoder
}

var jsonPushDecoderPool = sync.Pool{
	New: func() any {
		d := &jsonPushDecoder{}
		d.dec = jsontext.NewDecoder(&d.reader)
		return d
	},
}

func getJSONPushDecoder(b []byte) *jsonPushDecoder {
	d := jsonPushDecoderPool.Get().(*jsonPushDecoder)
	d.reader.Reset(b)
	d.dec.Reset(&d.reader)
	return d
}

func putJSONPushDecoder(d *jsonPushDecoder) {
	d.reader.Reset(nil)
	jsonPushDecoderPool.Put(d)
}

// DecodeJSON decodes the Loki JSON push format in a single streaming pass over
// b without intermediate map or [][]jsontext.Value allocations. Each value
// tuple is ["<ns>", "<line>"] or ["<ns>", "<line>", {metadata}]; the timestamp
// is nanoseconds since epoch as a string (RFC 3339 is also accepted, as in
// Loki). Unknown members are ignored and duplicate member names are rejected.
func DecodeJSON(ctx context.Context, b []byte) (*logs.PushRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d := getJSONPushDecoder(b)
	defer putJSONPushDecoder(d)
	dec := d.dec

	tok, err := dec.ReadToken()
	if err != nil {
		return nil, invalidf("JSON: %v", err)
	}
	switch tok.Kind() {
	case jsontext.KindNull:
		if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
			return nil, invalidf("JSON: trailing data")
		}
		return &logs.PushRequest{Streams: []logs.Stream{}}, nil
	case jsontext.KindBeginObject:
	default:
		return nil, invalidf("JSON: expected object, got %s", tok.Kind())
	}

	req := &logs.PushRequest{Streams: []logs.Stream{}}
	for dec.PeekKind() != jsontext.KindEndObject {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		keyTok, err := dec.ReadToken()
		if err != nil {
			return nil, invalidf("JSON: %v", err)
		}
		if keyTok.String() != "streams" {
			if err := dec.SkipValue(); err != nil {
				return nil, invalidf("JSON: %v", err)
			}
			continue
		}
		if err := decodeJSONStreams(ctx, dec, req); err != nil {
			return nil, err
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, invalidf("JSON: %v", err)
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, invalidf("JSON: trailing data")
		}
		return nil, invalidf("JSON: %v", err)
	}
	return req, nil
}

func decodeJSONStreams(ctx context.Context, dec *jsontext.Decoder, req *logs.PushRequest) error {
	tok, err := dec.ReadToken()
	if err != nil {
		return invalidf("JSON: %v", err)
	}
	if tok.Kind() == jsontext.KindNull {
		return nil
	}
	if tok.Kind() != jsontext.KindBeginArray {
		return invalidf("JSON: streams must be an array")
	}
	for i := 0; dec.PeekKind() != jsontext.KindEndArray; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		s, err := decodeJSONStream(ctx, dec, i)
		if err != nil {
			return err
		}
		req.Streams = append(req.Streams, s)
	}
	if _, err := dec.ReadToken(); err != nil {
		return invalidf("JSON: %v", err)
	}
	return nil
}

func decodeJSONStream(ctx context.Context, dec *jsontext.Decoder, streamIdx int) (logs.Stream, error) {
	tok, err := dec.ReadToken()
	if err != nil {
		return logs.Stream{}, invalidf("JSON: %v", err)
	}
	if tok.Kind() == jsontext.KindNull {
		return logs.Stream{Labels: logs.Labels{}, Entries: []logs.Entry{}}, nil
	}
	if tok.Kind() != jsontext.KindBeginObject {
		return logs.Stream{}, invalidf("JSON: stream %d must be an object", streamIdx)
	}
	s := logs.Stream{Labels: logs.Labels{}, Entries: []logs.Entry{}}
	for dec.PeekKind() != jsontext.KindEndObject {
		if err := ctx.Err(); err != nil {
			return logs.Stream{}, err
		}
		keyTok, err := dec.ReadToken()
		if err != nil {
			return logs.Stream{}, invalidf("JSON: %v", err)
		}
		switch keyTok.String() {
		case "stream":
			ls, err := decodeJSONLabelObject(dec, true)
			if err != nil {
				return logs.Stream{}, invalidf("stream %d labels: %v", streamIdx, err)
			}
			s.Labels = ls
		case "values":
			entries, err := decodeJSONValues(ctx, dec, streamIdx)
			if err != nil {
				return logs.Stream{}, err
			}
			s.Entries = entries
		default:
			if err := dec.SkipValue(); err != nil {
				return logs.Stream{}, invalidf("JSON: %v", err)
			}
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return logs.Stream{}, invalidf("JSON: %v", err)
	}
	if err := s.Labels.Validate(); err != nil {
		return logs.Stream{}, invalidf("stream %d labels: %v", streamIdx, err)
	}
	return s, nil
}

func decodeJSONValues(ctx context.Context, dec *jsontext.Decoder, streamIdx int) ([]logs.Entry, error) {
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, invalidf("JSON: %v", err)
	}
	if tok.Kind() == jsontext.KindNull {
		return []logs.Entry{}, nil
	}
	if tok.Kind() != jsontext.KindBeginArray {
		return nil, invalidf("JSON: stream %d values must be an array", streamIdx)
	}
	entries := []logs.Entry{}
	for j := 0; dec.PeekKind() != jsontext.KindEndArray; j++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e, err := decodeJSONTuple(dec)
		if err != nil {
			return nil, invalidf("stream %d value %d: %v", streamIdx, j, err)
		}
		entries = append(entries, e)
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, invalidf("JSON: %v", err)
	}
	return entries, nil
}

func decodeJSONTuple(dec *jsontext.Decoder) (logs.Entry, error) {
	tok, err := dec.ReadToken()
	if err != nil {
		return logs.Entry{}, invalidf("JSON: %v", err)
	}
	if tok.Kind() == jsontext.KindNull {
		return logs.Entry{}, invalidf("value tuple has 0 elements, want 2 or 3")
	}
	if tok.Kind() != jsontext.KindBeginArray {
		return logs.Entry{}, invalidf("JSON: value tuple must be an array")
	}

	// Element 0: timestamp string.
	if dec.PeekKind() == jsontext.KindEndArray {
		_, _ = dec.ReadToken()
		return logs.Entry{}, invalidf("value tuple has 0 elements, want 2 or 3")
	}
	tsTok, err := dec.ReadToken()
	if err != nil {
		return logs.Entry{}, invalidf("JSON: %v", err)
	}
	if tsTok.Kind() != jsontext.KindString {
		return logs.Entry{}, invalidf("timestamp must be a string")
	}
	t, err := parseJSONTS(tsTok.String())
	if err != nil {
		return logs.Entry{}, err
	}

	// Element 1: line string.
	if dec.PeekKind() == jsontext.KindEndArray {
		_, _ = dec.ReadToken()
		return logs.Entry{}, invalidf("value tuple has 1 elements, want 2 or 3")
	}
	lineTok, err := dec.ReadToken()
	if err != nil {
		return logs.Entry{}, invalidf("JSON: %v", err)
	}
	if lineTok.Kind() != jsontext.KindString {
		return logs.Entry{}, invalidf("line must be a string")
	}
	e := logs.Entry{Timestamp: t, Line: lineTok.String()}

	// Optional element 2: metadata object.
	if dec.PeekKind() != jsontext.KindEndArray {
		if dec.PeekKind() != jsontext.KindBeginObject {
			return logs.Entry{}, invalidf("metadata must be an object")
		}
		ls, err := decodeJSONLabelObject(dec, false)
		if err != nil {
			return logs.Entry{}, invalidf("metadata: %v", err)
		}
		if err := ls.Validate(); err != nil {
			return logs.Entry{}, invalidf("metadata: %v", err)
		}
		e.Metadata = ls
	}

	// Must end after 2 or 3 elements.
	if dec.PeekKind() != jsontext.KindEndArray {
		extra := 3
		for dec.PeekKind() != jsontext.KindEndArray {
			if err := dec.SkipValue(); err != nil {
				return logs.Entry{}, invalidf("JSON: %v", err)
			}
			extra++
		}
		_, _ = dec.ReadToken()
		return logs.Entry{}, invalidf("value tuple has %d elements, want 2 or 3", extra)
	}
	if _, err := dec.ReadToken(); err != nil {
		return logs.Entry{}, invalidf("JSON: %v", err)
	}
	return e, nil
}

// decodeJSONLabelObject reads a JSON object of string -> non-null string pairs
// directly into a sorted logs.Labels slice. allowNull permits a JSON null in
// place of the object (matching Go map unmarshaling for stream.Stream).
func decodeJSONLabelObject(dec *jsontext.Decoder, allowNull bool) (logs.Labels, error) {
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, invalidf("JSON: %v", err)
	}
	if tok.Kind() == jsontext.KindNull && allowNull {
		return logs.Labels{}, nil
	}
	if tok.Kind() != jsontext.KindBeginObject {
		return nil, invalidf("JSON: expected object, got %s", tok.Kind())
	}
	ls := logs.Labels{}
	sorted := true
	for dec.PeekKind() != jsontext.KindEndObject {
		kTok, err := dec.ReadToken()
		if err != nil {
			return nil, invalidf("JSON: %v", err)
		}
		name := kTok.String()
		vTok, err := dec.ReadToken()
		if err != nil {
			return nil, invalidf("JSON: %v", err)
		}
		if vTok.Kind() == jsontext.KindNull {
			return nil, invalidf("label %q has a null value", name)
		}
		if vTok.Kind() != jsontext.KindString {
			return nil, invalidf("JSON: label %q must be a string", name)
		}
		if len(ls) > 0 && ls[len(ls)-1].Name >= name {
			sorted = false
		}
		ls = append(ls, logs.Label{Name: name, Value: vTok.String()})
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, invalidf("JSON: %v", err)
	}
	if !sorted {
		slices.SortFunc(ls, func(a, b logs.Label) int { return cmp.Compare(a.Name, b.Name) })
	}
	return ls, nil
}

// parseJSONTS parses a Loki JSON timestamp: nanoseconds since the Unix epoch
// as a decimal string, or RFC 3339 (with nanoseconds) as Loki also accepts.
func parseJSONTS(s string) (time.Time, error) {
	if ns, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(0, ns).UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, invalidf("timestamp %q is neither nanoseconds nor RFC 3339", s)
}

// MarshalJSON encodes req in the Loki JSON push format: nanosecond string
// timestamps, with a metadata object only on entries that have one.
func MarshalJSON(ctx context.Context, req *logs.PushRequest) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := jsonOutPush{Streams: make([]jsonOutStream, 0, len(req.Streams))}
	for i := range req.Streams {
		s := &req.Streams[i]
		js := jsonOutStream{Stream: s.Labels.Map(), Values: make([][]jsontext.Value, 0, len(s.Entries))}
		for j := range s.Entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			e := &s.Entries[j]
			if e.Timestamp.Before(jsonTSMin) || e.Timestamp.After(jsonTSMax) {
				return nil, invalidf("entry timestamp %s cannot be encoded as int64 nanoseconds", e.Timestamp)
			}
			tuple := make([]jsontext.Value, 2, 3)
			tuple[0], _ = json.Marshal(strconv.FormatInt(e.Timestamp.UnixNano(), 10))
			tuple[1], _ = json.Marshal(e.Line)
			if len(e.Metadata) > 0 {
				m, _ := json.Marshal(e.Metadata.Map())
				tuple = append(tuple, m)
			}
			js.Values = append(js.Values, tuple)
		}
		out.Streams = append(out.Streams, js)
	}
	return json.Marshal(out)
}
