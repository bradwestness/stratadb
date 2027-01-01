package stratadb

import (
	"context"
	"encoding/hex"
	"strings"
)

// IndexScanOptions configures an indexed scan (`IX-01`..`IX-06`).
type IndexScanOptions struct {
	Limit            int
	AllowPartial     bool
	SkipSourceVerify bool
	FilterCEL        string
	Consistency      string
}

// DeleteRangeOptions configures a bounded half-open range deletion (`StrataData/DeleteRange`).
type DeleteRangeOptions struct {
	StartKey        []any
	StartKeyEncoded string
	EndKey          []any
	MaxDeletes      uint32
	Durability      string
}

// WithScanConsistency sets the read consistency mode on a Scan request.
func WithScanConsistency(mode string) ScanOption {
	return func(m map[string]any) { m["consistency"] = mode }
}

// WithIndexHint sets the local secondary index hint on a Scan request.
func WithIndexHint(indexName string) ScanOption {
	return func(m map[string]any) { m["index_hint"] = indexName }
}

// DeleteRange executes a bounded half-open range deletion on this keyspace.
func (ks *Keyspace[T]) DeleteRange(ctx context.Context, opts DeleteRangeOptions) (CallResult, error) {
	args := map[string]any{"keyspace": ks.ref}
	if len(opts.StartKey) > 0 {
		nk, err := NormalizeKeyComponents(opts.StartKey)
		if err != nil {
			return CallResult{}, err
		}
		args["start_key"] = nk
	}
	if opts.StartKeyEncoded != "" {
		args["start_key_encoded"] = opts.StartKeyEncoded
	}
	if len(opts.EndKey) > 0 {
		nk, err := NormalizeKeyComponents(opts.EndKey)
		if err != nil {
			return CallResult{}, err
		}
		args["end_key"] = nk
	}
	if opts.MaxDeletes > 0 {
		args["max_deletes"] = opts.MaxDeletes
	}
	if opts.Durability != "" {
		args["durability"] = opts.Durability
	}
	return ks.client.DeleteRange(ctx, args)
}

// IndexScan executes an indexed scan with 10 s cached schema check and (sourceEpoch, sourcePosition) verify.
func (ks *Keyspace[T]) IndexScan(ctx context.Context, indexName, pattern string, opts IndexScanOptions) ([]Document[T], error) {
	scope, err := ks.client.checkIndexQueryableScope(ctx, ks.ref["namespace"], ks.ref["keyspace"], indexName, opts.AllowPartial)
	if err != nil {
		return nil, err
	}
	if scope == "local" {
		scanOpts := []ScanOption{WithIndexHint(indexName)}
		if opts.Limit > 0 {
			scanOpts = append(scanOpts, WithLimit(opts.Limit))
		}
		if opts.FilterCEL != "" {
			scanOpts = append(scanOpts, WithFilterCEL(opts.FilterCEL))
		}
		if opts.Consistency != "" {
			scanOpts = append(scanOpts, WithScanConsistency(opts.Consistency))
		}
		page, err := ks.Scan(ctx, pattern, scanOpts...)
		if err != nil {
			return nil, err
		}
		return page.Documents, nil
	}
	parsed, err := ParseKeyPattern(pattern)
	if err != nil {
		return nil, err
	}
	pat := make([]any, len(parsed))
	for i, el := range parsed {
		pat[i] = patternElementToJSON(el)
	}
	scanArgs := map[string]any{
		"keyspace": map[string]string{
			"namespace": ks.ref["namespace"],
			"keyspace":  ks.ref["keyspace"] + ".index." + indexName,
		},
		"pattern": pat,
	}
	if opts.Limit > 0 {
		scanArgs["limit"] = opts.Limit
	}
	if opts.Consistency != "" {
		scanArgs["consistency"] = opts.Consistency
	}
	rawRes, err := ks.client.Scan(ctx, scanArgs)
	if err != nil {
		return nil, err
	}
	rawDocs, _ := rawRes.Value["documents"].([]any)
	if len(rawDocs) == 0 {
		return nil, nil
	}
	type expectedVer struct {
		hasEpoch bool
		epoch    uint64
		hasPos   bool
		pos      uint64
	}
	keys := make([]any, 0, len(rawDocs))
	expVersions := make([]expectedVer, 0, len(rawDocs))
	for _, item := range rawDocs {
		m, ok := item.(map[string]any)
		if !ok || isInternalIndexEntry(m) {
			continue
		}
		body, _ := m["json"].(map[string]any)
		if dead, _ := body["dead"].(bool); dead {
			continue
		}
		srcKey, ok := extractIndexSourceKey(body, m["key"])
		if !ok {
			continue
		}
		keys = append(keys, srcKey)
		var ev expectedVer
		if sp, ok := toUint64OK(body["sourcePosition"]); ok {
			ev.hasPos = true
			ev.pos = sp
			if se, ok := toUint64OK(body["sourceEpoch"]); ok {
				ev.hasEpoch = true
				ev.epoch = se
			}
		} else if sv, ok := toUint64OK(body["sourceVersion"]); ok {
			ev.hasPos = true
			ev.pos = sv
		} else if svMap, ok := body["source_version"].(map[string]any); ok {
			if pos, ok := toUint64OK(svMap["position"]); ok {
				ev.hasPos = true
				ev.pos = pos
				if ep, ok := toUint64OK(svMap["epoch"]); ok {
					ev.hasEpoch = true
					ev.epoch = ep
				}
			}
		}
		expVersions = append(expVersions, ev)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	gmArgs := map[string]any{"keyspace": ks.ref, "keys": keys}
	if opts.FilterCEL != "" {
		gmArgs["filter_cel"] = opts.FilterCEL
	}
	if opts.Consistency != "" {
		gmArgs["consistency"] = opts.Consistency
	}
	gmRes, err := ks.client.GetMany(ctx, gmArgs)
	if err != nil {
		return nil, err
	}
	fetched := make([]*Document[T], len(keys))
	items, _ := gmRes.Value["items"].([]any)
	for i, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		idx := i
		if ri, ok := toInt64OK(m["request_index"]); ok {
			idx = int(ri)
		}
		if idx >= 0 && idx < len(fetched) {
			doc, err := ks.parseOptionalDoc(m["document"])
			if err != nil {
				return nil, err
			}
			fetched[idx] = doc
		}
	}
	out := make([]Document[T], 0, len(fetched))
	for i, doc := range fetched {
		if doc == nil {
			continue
		}
		if !opts.SkipSourceVerify && expVersions[i].hasPos {
			if doc.Version.Position != expVersions[i].pos {
				continue
			}
			if expVersions[i].hasEpoch && doc.Version.Epoch != expVersions[i].epoch {
				continue
			}
		}
		out = append(out, *doc)
	}
	return out, nil
}

func isInternalIndexEntry(raw map[string]any) bool {
	if enc, ok := raw["encoded_key"].(string); ok {
		low := strings.ToLower(enc)
		if strings.HasPrefix(low, "fe") || (len(low) >= 10 && low[8:10] == "fe") {
			return true
		}
	}
	if key, ok := raw["key"].([]any); ok && len(key) > 0 {
		if s, ok := key[0].(string); ok && strings.HasPrefix(s, "\x01idx:") {
			return true
		}
	}
	return false
}

func extractIndexSourceKey(body map[string]any, rawKey any) (any, bool) {
	if hx, ok := body["source_key_hex"].(string); ok && hx != "" {
		return map[string]any{"$encoded_key": hx}, true
	}
	if hx, ok := body["sourceKeyHex"].(string); ok && hx != "" {
		return map[string]any{"$encoded_key": hx}, true
	}
	if sk, ok := body["sourceKey"].([]any); ok && len(sk) > 0 {
		return sk, true
	}
	if fk, ok := rawKey.([]any); ok && len(fk) > 0 {
		if last, ok := fk[len(fk)-1].(string); ok && (strings.HasPrefix(last, "0x") || strings.HasPrefix(last, "0X")) {
			return map[string]any{"$encoded_key": last[2:]}, true
		}
		return fk, true
	}
	return nil, false
}

func patternElementToJSON(el PatternElement) any {
	if el.Any {
		return "*"
	}
	switch el.Element.Type {
	case "bytes":
		return map[string]any{"$bytes": hex.EncodeToString(el.Element.Bytes)}
	case "uuid":
		return map[string]any{"$uuid": el.Element.Str}
	case "int64":
		return el.Element.Int64
	case "uint64":
		return el.Element.Uint64
	case "float64":
		return el.Element.Float64
	case "bool":
		return el.Element.Bool
	case "timestamp":
		return map[string]any{"$ts": el.Element.Int64}
	default:
		return el.Element.Str
	}
}

// CheckIndexQueryable validates an index is Active (or Building with allowPartial) using a 10 s cache.
func (c *Client) CheckIndexQueryable(ctx context.Context, namespace, keyspace, indexName string, allowPartial bool) error {
	_, err := c.checkIndexQueryableScope(ctx, namespace, keyspace, indexName, allowPartial)
	return err
}

func (c *Client) checkIndexQueryableScope(ctx context.Context, namespace, keyspace, indexName string, allowPartial bool) (string, error) {
	if namespace == "" {
		namespace = c.defaultKeyspace["namespace"]
	}
	if keyspace == "" {
		keyspace = c.defaultKeyspace["keyspace"]
	}
	cacheKey := namespace + "/" + keyspace
	spec, ok := c.routing.getCachedSchema(cacheKey)
	if !ok {
		res, err := c.DescribeKeyspace(ctx, namespace, keyspace)
		if err != nil {
			return "", err
		}
		rawSpec, ok := res.Value["spec"].(map[string]any)
		if !ok {
			return "", &StrataError{Kind: "IndexNotQueryable", Reason: "MISSING", Message: "index " + indexName + " missing", Attempts: 1}
		}
		spec = rawSpec
		c.routing.putCachedSchema(cacheKey, spec)
	}
	indexes, _ := spec["indexes"].([]any)
	for _, raw := range indexes {
		idx, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if name, _ := idx["name"].(string); name == indexName {
			st := int(toUint64(idx["state"]))
			if st == 2 || (st == 1 && allowPartial) {
				if toUint64(idx["scope"]) == 1 {
					return "local", nil
				}
				if sc, ok := idx["scope"].(string); ok && strings.EqualFold(sc, "local") {
					return "local", nil
				}
				return "global", nil
			}
			label := "UNKNOWN"
			if st == 1 {
				label = "BUILDING"
			} else if st == 3 {
				label = "DROPPING"
			}
			return "", &StrataError{Kind: "IndexNotQueryable", Reason: label, Message: "index " + indexName + " is " + label, Attempts: 1}
		}
	}
	return "", &StrataError{Kind: "IndexNotQueryable", Reason: "MISSING", Message: "index " + indexName + " not found", Attempts: 1}
}
