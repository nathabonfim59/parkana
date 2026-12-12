// Package ingest implements the ingester role: the Loki push endpoint, the
// WAL/memtable append path and the flush/upload loops to local Parquet and
// object storage.
package ingest

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"sync"

	"github.com/golang/snappy"

	"github.com/nathabonfim59/parkana/internal/ingest/pushcodec"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/lokiapi"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

// Default push limits, matching the -ingest.max-request-size and
// -ingest.max-line-size defaults.
const (
	DefaultMaxRequestBytes = 16 << 20  // 16 MiB
	DefaultMaxLineBytes    = 256 << 10 // 256 KiB
)

// ErrUnavailable is returned by an AppendFunc while the ingester is replaying
// its WAL or shutting down; the handler answers 503.
var ErrUnavailable = errors.New("ingest: not accepting pushes")

// AppendFunc records one fully validated push and returns at the configured
// acknowledgment point: WAL fsync plus memtable admission in always mode, or
// WAL write plus memtable admission in interval mode. Durable publication
// still waits for fsync. The handler answers 204 only on a nil return. Wrap
// ErrUnavailable for a 503 and ErrBackpressure for a 429 (a *BackpressureError
// also sets Retry-After); any other error maps to 500.
type AppendFunc func(ctx context.Context, id tenant.ID, req *logs.PushRequest) error

// ErrRejected marks a TransformFunc error caused by the pushed data; the
// handler answers 400 with the error text. Any other transform error is a
// server fault and answers 500.
var ErrRejected = errors.New("ingest: push rejected")

// TransformFunc rewrites a validated push before Append makes it durable
// (ingest pipelines, PLAN.md §6). It may drop entries or whole streams and
// change labels, metadata and lines; it must not modify req's backing arrays
// in place unless it returns req itself. The handler validates the returned
// request again, so a pipeline cannot store what a client could not push.
// A nil request or one without entries is acknowledged with 204 and nothing
// is appended. Wrap ErrRejected for a 400.
type TransformFunc func(ctx context.Context, id tenant.ID, req *logs.PushRequest) (*logs.PushRequest, error)

// PushOptions configures NewPushHandler.
type PushOptions struct {
	// MaxRequestBytes bounds the received body and every expanded
	// representation (gzip, snappy). Zero uses DefaultMaxRequestBytes.
	MaxRequestBytes int64
	// MaxLineBytes bounds one log line. Zero uses DefaultMaxLineBytes.
	MaxLineBytes int64
	// Append records the decoded push for the request's tenant. Required.
	Append AppendFunc
	// Transform, when set, runs after validation and before Append.
	Transform TransformFunc
}

// NewPushHandler returns a handler for lokiapi.Push. It decodes protobuf
// (snappy block format) and JSON bodies, optionally gzip-compressed,
// validates the whole request, calls Append and answers 204 only after it
// returns successfully. As in Loki, a request without streams answers 422 and
// one whose streams have no entries answers 204; neither reaches Transform or
// Append.
func NewPushHandler(o PushOptions) (http.Handler, error) {
	if o.Append == nil {
		return nil, errors.New("ingest: PushOptions.Append is required")
	}
	if o.MaxRequestBytes < 0 || o.MaxLineBytes < 0 {
		return nil, fmt.Errorf("ingest: negative push limit (%d, %d)", o.MaxRequestBytes, o.MaxLineBytes)
	}
	o.MaxRequestBytes = cmp.Or(o.MaxRequestBytes, DefaultMaxRequestBytes)
	o.MaxLineBytes = cmp.Or(o.MaxLineBytes, DefaultMaxLineBytes)
	return &pushHandler{o: o}, nil
}

type pushHandler struct{ o PushOptions }

func (h *pushHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	req, err := h.decode(r)
	if err != nil {
		lokiapi.Error(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.validate(req); err != nil {
		lokiapi.Error(w, http.StatusBadRequest, err.Error())
		return
	}
	// Like Loki's distributor, a push without streams is a client error and
	// one whose streams carry no entries is accepted with nothing stored.
	// Labels of entry-less streams were validated above, as Loki parses them.
	switch {
	case len(req.Streams) == 0:
		lokiapi.Error(w, http.StatusUnprocessableEntity, missingStreamsMsg)
		return
	case req.Entries() == 0:
		w.WriteHeader(http.StatusNoContent)
		return
	}
	ctx := r.Context()
	id := tenant.From(ctx)
	if h.o.Transform != nil {
		req, err = h.o.Transform(ctx, id, req)
		switch {
		case err != nil && ctx.Err() != nil:
			return // the client is gone; nothing to answer
		case errors.Is(err, ErrRejected):
			lokiapi.Error(w, http.StatusBadRequest, err.Error())
			return
		case err != nil:
			lokiapi.Error(w, http.StatusInternalServerError, "ingest: push transform failed")
			return
		case req == nil || req.Entries() == 0:
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if err := h.validate(req); err != nil {
			lokiapi.Error(w, http.StatusBadRequest, "ingest: transformed push is invalid: "+err.Error())
			return
		}
	}
	if err := h.o.Append(ctx, id, req); err != nil {
		if ctx.Err() != nil {
			return // the client is gone; nothing to answer
		}
		writeAppendError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// writeAppendError answers a failed Append, for the Loki and the OTLP route
// alike: 429 with Retry-After for back-pressure, 503 while the ingester is not
// accepting, 500 for anything else. The bodies are Loki-style plain text.
func writeAppendError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrBackpressure):
		if be, ok := errors.AsType[*BackpressureError](err); ok {
			w.Header().Set("Retry-After", strconv.FormatInt(retryAfterSeconds(be.RetryAfter), 10))
		}
		lokiapi.Error(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, ErrUnavailable):
		lokiapi.Error(w, http.StatusServiceUnavailable, err.Error())
	default:
		lokiapi.Error(w, http.StatusInternalServerError, "ingest: failed to persist push")
	}
}

// decode reads the bounded body, expands gzip, and decodes per Content-Type,
// matching Loki's parsePushRequestBody (pkg/loghttp/push): "application/json"
// decodes JSON; every other parseable type (typically
// "application/x-protobuf") is a snappy-block-compressed logproto.PushRequest.
// A missing or unparseable Content-Type is a client error, as in Loki.
var gzipReaderPool sync.Pool

func (h *pushHandler) decode(r *http.Request) (*logs.PushRequest, error) {
	limit := h.o.MaxRequestBytes
	raw, err := readBoundedHint(http.MaxBytesReader(nil, r.Body, limit), limit, r.ContentLength)
	if err != nil {
		return nil, err
	}
	switch enc := r.Header.Get("Content-Encoding"); enc {
	case "", "identity", "snappy":
		// Snappy is block compression decoded below for protobuf bodies.
	case "gzip":
		br := bytes.NewReader(raw)
		gz, _ := gzipReaderPool.Get().(*gzip.Reader)
		if gz == nil {
			gz, err = gzip.NewReader(br)
		} else {
			err = gz.Reset(br)
		}
		if err != nil {
			return nil, fmt.Errorf("ingest: gzip: %v", err)
		}
		raw, err = readBoundedHint(gz, limit, int64(len(raw))*2)
		_ = gz.Close()
		gzipReaderPool.Put(gz)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("ingest: unsupported content encoding %q", enc)
	}
	ct := r.Header.Get("Content-Type")
	mt, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return nil, fmt.Errorf("ingest: unsupported content type %q", ct)
	}
	if mt == "application/json" {
		return pushcodec.DecodeJSON(r.Context(), raw)
	}
	n, err := snappy.DecodedLen(raw)
	if err != nil {
		return nil, fmt.Errorf("ingest: malformed snappy data: %v", err)
	}
	if int64(n) > limit {
		return nil, errTooLarge
	}
	raw, err = snappy.Decode(make([]byte, n), raw)
	if err != nil {
		return nil, fmt.Errorf("ingest: malformed snappy data: %v", err)
	}
	return pushcodec.DecodeProto(r.Context(), raw)
}

var errTooLarge = errors.New("ingest: request body exceeds the limit")

// missingStreamsMsg is the 422 body for a push without streams, Loki's
// validation.MissingStreamsErrorMsg verbatim (pkg/validation/validate.go).
const missingStreamsMsg = "error at least one valid stream is required for ingestion"

// readBounded reads all of r and fails once the data exceeds max bytes.
func readBounded(r io.Reader, max int64) ([]byte, error) {
	return readBoundedHint(r, max, 0)
}

func readBoundedHint(r io.Reader, max, hint int64) ([]byte, error) {
	var buf bytes.Buffer
	if hint > 0 {
		buf.Grow(int(min(hint, max)) + 1)
	}
	_, err := buf.ReadFrom(io.LimitReader(r, max+1))
	if err != nil {
		return nil, fmt.Errorf("ingest: reading request body: %v", err)
	}
	if int64(buf.Len()) > max {
		return nil, errTooLarge
	}
	return buf.Bytes(), nil
}

// validate checks every stream's labels and metadata and applies the
// per-line limit before the request is handed to Append.
func (h *pushHandler) validate(req *logs.PushRequest) error {
	for si := range req.Streams {
		s := &req.Streams[si]
		if err := s.Labels.Validate(); err != nil {
			return err
		}
		for ei := range s.Entries {
			e := &s.Entries[ei]
			if int64(len(e.Line)) > h.o.MaxLineBytes {
				return fmt.Errorf("ingest: line exceeds %d bytes", h.o.MaxLineBytes)
			}
			if err := e.Metadata.Validate(); err != nil {
				return err
			}
		}
	}
	return nil
}
