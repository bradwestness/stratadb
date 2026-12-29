package stratadb

import (
	"context"
	"encoding/json"
	"iter"
	"time"
)

// DocVersion is a monotonic document commit version (epoch, position).
type DocVersion struct {
	Epoch    uint64 `json:"epoch"`
	Position uint64 `json:"position"`
}

// Document wraps a typed document returned by Get, GetMany, Patch, Delete, or Scan.
type Document[T any] struct {
	Key             []any
	Value           T
	Version         DocVersion
	UpdatedAtMicros int64
	ExpiresAtMicros *int64
}

// PutResult summarizes a committed typed Put operation.
type PutResult[T any] struct {
	Version      DocVersion
	Previous     *Document[T]
	Deduplicated bool
	Attempts     int
}

// PatchResult summarizes a committed typed Patch operation.
type PatchResult[T any] struct {
	Version      DocVersion
	Document     *Document[T]
	Deduplicated bool
	Attempts     int
}

// DeleteResult summarizes a committed typed Delete operation.
type DeleteResult[T any] struct {
	Deleted      bool
	Version      *DocVersion
	Previous     *Document[T]
	Deduplicated bool
	Attempts     int
}

// QueryMetrics reports server-side scan execution statistics.
type QueryMetrics struct {
	KeysExamined uint64
	DocsReturned uint64
	Seeks        uint64
}

// ScanPage holds a single page of typed documents returned by Scan.
type ScanPage[T any] struct {
	Documents       []Document[T]
	FilterErrors    uint64
	Metrics         *QueryMetrics
	Attempts        int
	NextPageToken   string
	Recommendations []QueryRecommendation
}

// IndexScanOptions configures an indexed scan (`IX-01`..`IX-06`).
type IndexScanOptions struct {
	Limit               int
	AllowPartial        bool
	SkipSourceVerify    bool
	Consistency         string
}

// Codec customizes JSON serialization for a typed Keyspace[T].
type Codec[T any] interface {
	Marshal(T) ([]byte, error)
	Unmarshal([]byte, *T) error
}

type stdJSONCodec[T any] struct{}

func (stdJSONCodec[T]) Marshal(v T) ([]byte, error)    { return json.Marshal(v) }
func (stdJSONCodec[T]) Unmarshal(b []byte, v *T) error { return json.Unmarshal(b, v) }

// Key builds a hierarchical document key slice from variadic components.
func Key(components ...any) []any { return components }

func PatchSet(path string, value any) map[string]any {
	return map[string]any{"op": "set", "path": path, "value": value}
}

func PatchAdd(path string, value any) map[string]any {
	return map[string]any{"op": "add", "path": path, "value": value}
}

func PatchReplace(path string, value any) map[string]any {
	return map[string]any{"op": "replace", "path": path, "value": value}
}

func PatchRemove(path string) map[string]any {
	return map[string]any{"op": "remove", "path": path}
}

func PatchIncrement(path string, delta any) map[string]any {
	return map[string]any{"op": "increment", "path": path, "delta": delta}
}

func PatchMove(fromPath, toPath string) map[string]any {
	return map[string]any{"op": "move", "from_path": fromPath, "path": toPath}
}

// PutOption configures a typed Put/Patch/Delete call.
type PutOption func(map[string]any)

func WithIfNotExists() PutOption { return func(m map[string]any) { m["if_not_exists"] = true } }

func WithIfVersion(v DocVersion) PutOption {
	return func(m map[string]any) {
		m["if_version"] = map[string]any{"epoch": v.Epoch, "position": v.Position}
	}
}

func WithIdempotencyKey(key string) PutOption { return func(m map[string]any) { m["idempotency_key"] = key } }
func WithTTLSeconds(seconds uint64) PutOption { return func(m map[string]any) { m["ttl_seconds"] = seconds } }
func WithTTL(d time.Duration) PutOption       { return func(m map[string]any) { m["_ttl_duration"] = d } }
func WithReturnPrevious() PutOption           { return func(m map[string]any) { m["return_previous"] = true } }
func WithDurability(mode string) PutOption    { return func(m map[string]any) { m["durability"] = mode } }

// ScanOption configures a typed Scan call.
type ScanOption func(map[string]any)

func WithFilterCEL(expr string) ScanOption { return func(m map[string]any) { m["filter_cel"] = expr } }
func WithLimit(limit int) ScanOption       { return func(m map[string]any) { m["limit"] = limit } }
func WithPageToken(tok string) ScanOption  { return func(m map[string]any) { m["page_token"] = tok } }
func WithIncludeMetrics() ScanOption       { return func(m map[string]any) { m["include_metrics"] = true } }
func WithReverse() ScanOption              { return func(m map[string]any) { m["reverse"] = true } }

// KeyspaceOption configures a typed Keyspace[T].
type KeyspaceOption[T any] func(*Keyspace[T])

// WithCodec overrides the default encoding/json codec on a Keyspace[T].
func WithCodec[T any](codec Codec[T]) KeyspaceOption[T] {
	return func(ks *Keyspace[T]) { ks.codec = codec }
}

// Keyspace provides strongly-typed generic CRUD, Batch, Patch, Scan, and IndexScan methods.
type Keyspace[T any] struct {
	client *Client
	ref    map[string]string
	codec  Codec[T]
}

// OpenKeyspace returns a typed Keyspace[T] handle bound to namespace/keyspace.
func OpenKeyspace[T any](client *Client, namespace, keyspace string, opts ...KeyspaceOption[T]) *Keyspace[T] {
	if namespace == "" {
		namespace = client.defaultKeyspace["namespace"]
	}
	if keyspace == "" {
		keyspace = client.defaultKeyspace["keyspace"]
	}
	ks := &Keyspace[T]{
		client: client,
		ref:    map[string]string{"namespace": namespace, "keyspace": keyspace},
		codec:  stdJSONCodec[T]{},
	}
	for _, opt := range opts {
		opt(ks)
	}
	return ks
}

func (ks *Keyspace[T]) Get(ctx context.Context, key []any) (*Document[T], error) {
	normKey, err := NormalizeKeyComponents(key)
	if err != nil {
		return nil, err
	}
	res, err := ks.client.Get(ctx, map[string]any{"keyspace": ks.ref, "key": normKey})
	if err != nil {
		return nil, err
	}
	return ks.parseOptionalDoc(res.Value["document"])
}

func (ks *Keyspace[T]) GetMany(ctx context.Context, keys [][]any) ([]*Document[T], error) {
	normKeys := make([][]any, len(keys))
	for i, k := range keys {
		nk, err := NormalizeKeyComponents(k)
		if err != nil {
			return nil, err
		}
		normKeys[i] = nk
	}
	res, err := ks.client.GetMany(ctx, map[string]any{"keyspace": ks.ref, "keys": normKeys})
	if err != nil {
		return nil, err
	}
	out := make([]*Document[T], len(keys))
	items, _ := res.Value["items"].([]any)
	for i, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		idx := i
		if ri, ok := m["request_index"].(float64); ok {
			idx = int(ri)
		}
		if idx >= 0 && idx < len(out) {
			doc, err := ks.parseOptionalDoc(m["document"])
			if err != nil {
				return nil, err
			}
			out[idx] = doc
		}
	}
	return out, nil
}

func (ks *Keyspace[T]) Put(ctx context.Context, key []any, doc T, opts ...PutOption) (PutResult[T], error) {
	normKey, err := NormalizeKeyComponents(key)
	if err != nil {
		return PutResult[T]{}, err
	}
	raw, err := ks.codec.Marshal(doc)
	if err != nil {
		return PutResult[T]{}, &StrataError{Kind: "InvalidArgument", Reason: "MARSHAL_ERROR", Message: err.Error(), Attempts: 1}
	}
	var jsonVal any
	if err := json.Unmarshal(raw, &jsonVal); err != nil {
		return PutResult[T]{}, &StrataError{Kind: "InvalidArgument", Reason: "BAD_JSON", Message: err.Error(), Attempts: 1}
	}
	args := map[string]any{"keyspace": ks.ref, "key": normKey, "json": jsonVal}
	if err := applyPutOpts(args, opts); err != nil {
		return PutResult[T]{}, err
	}
	res, err := ks.client.Put(ctx, args)
	if err != nil {
		return PutResult[T]{}, err
	}
	prev, err := ks.parseOptionalDoc(res.Value["previous"])
	if err != nil {
		return PutResult[T]{}, err
	}
	dedup, _ := res.Value["deduplicated"].(bool)
	return PutResult[T]{Version: parseDocVersion(res.Value["version"]), Previous: prev, Deduplicated: dedup, Attempts: res.Attempts}, nil
}

func (ks *Keyspace[T]) Patch(ctx context.Context, key []any, ops []map[string]any, opts ...PutOption) (PatchResult[T], error) {
	normKey, err := NormalizeKeyComponents(key)
	if err != nil {
		return PatchResult[T]{}, err
	}
	args := map[string]any{"keyspace": ks.ref, "key": normKey, "ops": ops, "return_document": true}
	if err := applyPutOpts(args, opts); err != nil {
		return PatchResult[T]{}, err
	}
	res, err := ks.client.Patch(ctx, args)
	if err != nil {
		return PatchResult[T]{}, err
	}
	doc, err := ks.parseOptionalDoc(res.Value["document"])
	if err != nil {
		return PatchResult[T]{}, err
	}
	dedup, _ := res.Value["deduplicated"].(bool)
	return PatchResult[T]{Version: parseDocVersion(res.Value["version"]), Document: doc, Deduplicated: dedup, Attempts: res.Attempts}, nil
}

func (ks *Keyspace[T]) Delete(ctx context.Context, key []any, opts ...PutOption) (DeleteResult[T], error) {
	normKey, err := NormalizeKeyComponents(key)
	if err != nil {
		return DeleteResult[T]{}, err
	}
	args := map[string]any{"keyspace": ks.ref, "key": normKey}
	if err := applyPutOpts(args, opts); err != nil {
		return DeleteResult[T]{}, err
	}
	res, err := ks.client.Delete(ctx, args)
	if err != nil {
		return DeleteResult[T]{}, err
	}
	prev, err := ks.parseOptionalDoc(res.Value["previous"])
	if err != nil {
		return DeleteResult[T]{}, err
	}
	deleted, _ := res.Value["deleted"].(bool)
	dedup, _ := res.Value["deduplicated"].(bool)
	var verPtr *DocVersion
	if res.Value["version"] != nil {
		v := parseDocVersion(res.Value["version"])
		verPtr = &v
	}
	return DeleteResult[T]{Deleted: deleted, Version: verPtr, Previous: prev, Deduplicated: dedup, Attempts: res.Attempts}, nil
}

func (ks *Keyspace[T]) Batch(ctx context.Context, ops []map[string]any, opts ...PutOption) (CallResult, error) {
	args := map[string]any{"keyspace": ks.ref, "ops": ops}
	if err := applyPutOpts(args, opts); err != nil {
		return CallResult{}, err
	}
	return ks.client.Batch(ctx, args)
}

func (ks *Keyspace[T]) Scan(ctx context.Context, pattern string, opts ...ScanOption) (ScanPage[T], error) {
	parsed, err := ParseKeyPattern(pattern)
	if err != nil {
		return ScanPage[T]{}, err
	}
	pat := make([]any, len(parsed))
	for i, el := range parsed {
		if el.Any {
			pat[i] = "*"
		} else {
			pat[i] = el.Element.Str
		}
	}
	args := map[string]any{"keyspace": ks.ref, "pattern": pat}
	for _, opt := range opts {
		opt(args)
	}
	res, err := ks.client.Scan(ctx, args)
	if err != nil {
		return ScanPage[T]{}, err
	}
	rawDocs, _ := res.Value["documents"].([]any)
	docs := make([]Document[T], 0, len(rawDocs))
	for _, item := range rawDocs {
		doc, err := ks.parseDoc(item)
		if err != nil {
			return ScanPage[T]{}, err
		}
		docs = append(docs, doc)
	}
	var metrics *QueryMetrics
	if m, ok := res.Value["metrics"].(map[string]any); ok {
		metrics = &QueryMetrics{
			KeysExamined: toUint64(m["keys_examined"]),
			DocsReturned: toUint64(m["docs_returned"]),
			Seeks:        toUint64(m["seeks"]),
		}
	}
	nextTok, _ := res.Value["next_page_token"].(string)
	_, hasFilter := args["filter_cel"]
	return ScanPage[T]{
		Documents:       docs,
		FilterErrors:    toUint64(res.Value["filter_errors"]),
		Metrics:         metrics,
		Attempts:        res.Attempts,
		NextPageToken:   nextTok,
		Recommendations: AnalyzeQuery(metrics, hasFilter),
	}, nil
}

// ScanIter yields typed documents across all pages using Go's range-over-func iterator protocol.
func (ks *Keyspace[T]) ScanIter(ctx context.Context, pattern string, opts ...ScanOption) iter.Seq2[Document[T], error] {
	return func(yield func(Document[T], error) bool) {
		var pageToken string
		for {
			callOpts := append([]ScanOption(nil), opts...)
			if pageToken != "" {
				callOpts = append(callOpts, WithPageToken(pageToken))
			}
			page, err := ks.Scan(ctx, pattern, callOpts...)
			if err != nil {
				var zero Document[T]
				yield(zero, err)
				return
			}
			for _, doc := range page.Documents {
				if !yield(doc, nil) {
					return
				}
			}
			if page.NextPageToken == "" {
				return
			}
			pageToken = page.NextPageToken
		}
	}
}

// IndexScan executes an indexed scan with 10 s cached schema check and sourceVersion verify.
func (ks *Keyspace[T]) IndexScan(ctx context.Context, indexName, pattern string, opts IndexScanOptions) ([]Document[T], error) {
	if err := ks.client.CheckIndexQueryable(ctx, ks.ref["namespace"], ks.ref["keyspace"], indexName, opts.AllowPartial); err != nil {
		return nil, err
	}
	idxKs := OpenKeyspace[map[string]any](ks.client, ks.ref["namespace"], ks.ref["keyspace"]+"."+indexName)
	var scanOpts []ScanOption
	if opts.Limit > 0 {
		scanOpts = append(scanOpts, WithLimit(opts.Limit))
	}
	page, err := idxKs.Scan(ctx, pattern, scanOpts...)
	if err != nil || len(page.Documents) == 0 {
		return nil, err
	}
	keys := make([][]any, len(page.Documents))
	expVersions := make([]uint64, len(page.Documents))
	hasExp := make([]bool, len(page.Documents))
	for i, d := range page.Documents {
		if sk, ok := d.Value["sourceKey"].([]any); ok {
			keys[i] = sk
		} else {
			keys[i] = d.Key
		}
		if sv, ok := d.Value["sourceVersion"].(float64); ok && sv >= 0 {
			expVersions[i] = uint64(sv)
			hasExp[i] = true
		}
	}
	fetched, err := ks.GetMany(ctx, keys)
	if err != nil {
		return nil, err
	}
	out := make([]Document[T], 0, len(fetched))
	for i, doc := range fetched {
		if doc == nil {
			continue
		}
		if !opts.SkipSourceVerify && hasExp[i] && doc.Version.Position < expVersions[i] {
			continue
		}
		out = append(out, *doc)
	}
	return out, nil
}

func applyPutOpts(args map[string]any, opts []PutOption) error {
	for _, opt := range opts {
		opt(args)
	}
	if rawDur, ok := args["_ttl_duration"].(time.Duration); ok {
		delete(args, "_ttl_duration")
		secs, err := ValidateTTL(rawDur)
		if err != nil {
			return err
		}
		args["ttl_seconds"] = secs
	}
	return nil
}

func (ks *Keyspace[T]) parseOptionalDoc(raw any) (*Document[T], error) {
	if raw == nil {
		return nil, nil
	}
	doc, err := ks.parseDoc(raw)
	if err != nil {
		return nil, err
	}
	return &doc, nil
}

func (ks *Keyspace[T]) parseDoc(raw any) (Document[T], error) {
	m, ok := raw.(map[string]any)
	if !ok {
		return Document[T]{}, &StrataError{Kind: "Deserialization", Reason: "BAD_DOC", Message: "expected document object", Attempts: 1}
	}
	bodyBytes, err := json.Marshal(m["json"])
	if err != nil {
		return Document[T]{}, &StrataError{Kind: "Deserialization", Reason: "BAD_JSON", Message: err.Error(), Attempts: 1}
	}
	var val T
	if err := ks.codec.Unmarshal(bodyBytes, &val); err != nil {
		return Document[T]{}, &StrataError{Kind: "Deserialization", Reason: "UNMARSHAL_ERROR", Message: err.Error(), Attempts: 1}
	}
	keySlice, _ := m["key"].([]any)
	var expPtr *int64
	if exp, ok := m["expires_at_micros"].(float64); ok {
		v := int64(exp)
		expPtr = &v
	}
	return Document[T]{
		Key:             keySlice,
		Value:           val,
		Version:         parseDocVersion(m["version"]),
		UpdatedAtMicros: int64(toUint64(m["updated_at_micros"])),
		ExpiresAtMicros: expPtr,
	}, nil
}

func parseDocVersion(raw any) DocVersion {
	m, ok := raw.(map[string]any)
	if !ok {
		return DocVersion{}
	}
	return DocVersion{Epoch: toUint64(m["epoch"]), Position: toUint64(m["position"])}
}

func toUint64(raw any) uint64 {
	if f, ok := raw.(float64); ok && f >= 0 {
		return uint64(f)
	}
	return 0
}
