package stratadb

import "context"

// IndexScanOptions configures an indexed scan (`IX-01`..`IX-06`).
type IndexScanOptions struct {
	Limit            int
	AllowPartial     bool
	SkipSourceVerify bool
	FilterCEL        string
	Consistency      string
}

// WithScanConsistency sets the read consistency mode on a Scan request.
func WithScanConsistency(mode string) ScanOption {
	return func(m map[string]any) { m["consistency"] = mode }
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
	if opts.Consistency != "" {
		scanOpts = append(scanOpts, WithScanConsistency(opts.Consistency))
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
	fetched, err := ks.getManyWithArgs(ctx, keys, opts.FilterCEL, opts.Consistency)
	if err != nil {
		return nil, err
	}
	out := make([]Document[T], 0, len(fetched))
	for i, doc := range fetched {
		if doc == nil {
			continue
		}
		if !opts.SkipSourceVerify && hasExp[i] && doc.Version.Position != expVersions[i] {
			continue
		}
		out = append(out, *doc)
	}
	return out, nil
}
