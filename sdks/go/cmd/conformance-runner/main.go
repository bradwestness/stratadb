// Thin Go stdio JSON-lines conformance runner (`specs/conformance.md` §1.3).
package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

type runnerReq struct {
	Op   string         `json:"op"`
	Args map[string]any `json:"args"`
}

type runnerErr struct {
	Kind           string `json:"kind"`
	Reason         string `json:"reason"`
	Message        string `json:"message"`
	OutcomeUnknown bool   `json:"outcome_unknown"`
}

type runnerResp struct {
	OK       bool       `json:"ok"`
	Value    any        `json:"value"`
	Error    *runnerErr `json:"error"`
	Attempts int        `json:"attempts"`
}

func okJSON(val any, attempts int) runnerResp {
	return runnerResp{OK: true, Value: val, Attempts: attempts}
}

func errJSON(err error) runnerResp {
	var se *stratadb.StrataError
	if errors.As(err, &se) {
		att := se.Attempts
		if att <= 0 {
			att = 1
		}
		return runnerResp{
			OK: false,
			Error: &runnerErr{
				Kind:           se.Kind,
				Reason:         se.Reason,
				Message:        se.Message,
				OutcomeUnknown: se.OutcomeUnknown,
			},
			Attempts: att,
		}
	}
	return runnerResp{
		OK: false,
		Error: &runnerErr{
			Kind:    "Internal",
			Reason:  "INTERNAL",
			Message: err.Error(),
		},
		Attempts: 1,
	}
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	writer := bufio.NewWriter(os.Stdout)
	var client *stratadb.Client

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req runnerReq
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			emit(writer, errJSON(&stratadb.StrataError{Kind: "InvalidArgument", Reason: "BAD_JSON", Message: err.Error(), Attempts: 1}))
			continue
		}
		resp, shouldClose := handle(req, &client)
		emit(writer, resp)
		if shouldClose {
			break
		}
	}
}

func emit(w *bufio.Writer, resp runnerResp) {
	b, _ := json.Marshal(resp)
	_, _ = w.Write(b)
	_ = w.WriteByte('\n')
	_ = w.Flush()
}

func buildTokenProvider(raw any) stratadb.TokenProvider {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	tokens := make([]string, len(arr))
	for i, item := range arr {
		tokens[i], _ = item.(string)
	}
	var mu sync.Mutex
	idx := 0
	return func(_ context.Context, forceRefresh bool) (stratadb.AccessToken, error) {
		mu.Lock()
		defer mu.Unlock()
		if forceRefresh && idx+1 < len(tokens) {
			idx++
		}
		return stratadb.AccessToken{Token: tokens[idx], ExpiresAt: time.Now().Add(time.Hour)}, nil
	}
}

func handle(req runnerReq, clientPtr **stratadb.Client) (runnerResp, bool) {
	args := req.Args
	if args == nil {
		args = map[string]any{}
	}
	ctx := context.Background()
	switch req.Op {
	case "configure":
		if *clientPtr != nil {
			_ = (*clientPtr).Close()
		}
		baseURL, _ := args["base_url"].(string)
		ns, _ := args["namespace"].(string)
		ks, _ := args["keyspace"].(string)
		maxRetries := 3
		if f, ok := args["max_retries"].(float64); ok {
			maxRetries = int(f)
		}
		provider := buildTokenProvider(args["refresh_tokens"])
		bearer := ""
		if provider == nil {
			bearer, _ = args["bearer_token"].(string)
		}
		*clientPtr = stratadb.NewClient(stratadb.ClientConfig{
			BaseURL:       baseURL,
			Namespace:     ns,
			Keyspace:      ks,
			MaxRetries:    maxRetries,
			BearerToken:   bearer,
			TokenProvider: provider,
		})
		return okJSON(map[string]any{"configured": true}, 1), false
	case "encode_key":
		elems, err := parseTypedElements(args["elements"])
		if err != nil {
			return errJSON(err), false
		}
		encoded, err := stratadb.EncodeKeyTuple(elems)
		if err != nil {
			return errJSON(err), false
		}
		return okJSON(map[string]any{"hex": hex.EncodeToString(encoded)}, 1), false
	case "field_name":
		name, _ := args["name"].(string)
		policy, _ := args["policy"].(string)
		return okJSON(map[string]any{"translated": stratadb.TranslateFieldName(name, policy)}, 1), false
	case "parse_pattern":
		pat, _ := args["pattern"].(string)
		parsed, err := stratadb.ParseKeyPattern(pat)
		if err != nil {
			return errJSON(err), false
		}
		return okJSON(map[string]any{"count": len(parsed)}, 1), false
	case "encrypt_field":
		keyID, _ := args["key_id"].(string)
		keyHex, _ := args["key_hex"].(string)
		aad, _ := args["aad"].(string)
		rawKey, err := hex.DecodeString(keyHex)
		if err != nil {
			return errJSON(&stratadb.StrataError{Kind: "InvalidArgument", Reason: "BAD_HEX", Message: err.Error(), Attempts: 1}), false
		}
		enc, err := stratadb.NewFieldEncryptor(keyID, rawKey)
		if err != nil {
			return errJSON(err), false
		}
		env, err := enc.EncryptValue(args["value"], aad)
		if err != nil {
			return errJSON(err), false
		}
		return okJSON(map[string]any{"envelope": env}, 1), false
	case "decrypt_field":
		keyID, _ := args["key_id"].(string)
		keyHex, _ := args["key_hex"].(string)
		aad, _ := args["aad"].(string)
		rawKey, err := hex.DecodeString(keyHex)
		if err != nil {
			return errJSON(&stratadb.StrataError{Kind: "InvalidArgument", Reason: "BAD_HEX", Message: err.Error(), Attempts: 1}), false
		}
		enc, err := stratadb.NewFieldEncryptor(keyID, rawKey)
		if err != nil {
			return errJSON(err), false
		}
		envBytes, err := json.Marshal(args["envelope"])
		if err != nil {
			return errJSON(err), false
		}
		var env stratadb.EncryptedFieldEnvelope
		if err := json.Unmarshal(envBytes, &env); err != nil {
			return errJSON(err), false
		}
		var plain any
		if err := enc.DecryptValue(env, aad, &plain); err != nil {
			return errJSON(err), false
		}
		return okJSON(map[string]any{"value": plain}, 1), false
	case "close":
		if *clientPtr != nil {
			_ = (*clientPtr).Close()
		}
		return okJSON(map[string]any{"closed": true}, 1), true
	default:
		if *clientPtr == nil {
			return errJSON(&stratadb.StrataError{Kind: "InvalidArgument", Reason: "NOT_CONFIGURED", Message: "runner not configured", Attempts: 1}), false
		}
		res, err := dispatchRPC(ctx, *clientPtr, req.Op, args)
		if err != nil {
			return errJSON(err), false
		}
		return okJSON(res.Value, res.Attempts), false
	}
}

func dispatchRPC(ctx context.Context, c *stratadb.Client, op string, args map[string]any) (stratadb.CallResult, error) {
	ksMap, _ := args["keyspace"].(map[string]any)
	ns, _ := ksMap["namespace"].(string)
	ks, _ := ksMap["keyspace"].(string)
	switch op {
	case "health":
		return c.Health(ctx)
	case "get_routing":
		return c.GetRouting(ctx)
	case "describe_keyspace":
		return c.DescribeKeyspace(ctx, ns, ks)
	case "create_keyspace":
		spec, _ := args["spec"].(map[string]any)
		ifNotExists := true
		if b, ok := args["if_not_exists"].(bool); ok {
			ifNotExists = b
		}
		return c.CreateKeyspace(ctx, spec, ifNotExists)
	case "list_keyspaces":
		nsArg, _ := args["namespace"].(string)
		return c.ListKeyspaces(ctx, nsArg)
	case "drop_keyspace":
		var grace *uint64
		if f, ok := args["grace_period_seconds"].(float64); ok {
			g := uint64(f)
			grace = &g
		}
		return c.DropKeyspace(ctx, ns, ks, grace)
	case "undrop_keyspace":
		return c.UndropKeyspace(ctx, ns, ks)
	case "list_consumers":
		return c.ListConsumers(ctx, ns, ks)
	case "drop_consumer":
		cg, _ := args["consumer_group"].(string)
		force, _ := args["force"].(bool)
		return c.DropConsumer(ctx, cg, force, ns, ks)
	case "get_index_advice":
		return c.GetIndexAdvice(ctx, ns, ks)
	case "get_as_of":
		key, _ := args["key"].([]any)
		asOf, _ := args["as_of_micros"].(float64)
		cons, _ := args["consistency"].(string)
		return c.GetAsOf(ctx, key, int64(asOf), cons, ns, ks)
	case "history":
		return c.History(ctx, args)
	case "aggregate":
		return c.Aggregate(ctx, args)
	case "watch":
		return c.WatchBatch(ctx, args)
	case "put":
		return c.Put(ctx, args)
	case "get":
		return c.Get(ctx, args)
	case "get_many":
		return c.GetMany(ctx, args)
	case "patch":
		return c.Patch(ctx, args)
	case "delete":
		return c.Delete(ctx, args)
	case "batch":
		return c.Batch(ctx, args)
	case "scan":
		return c.Scan(ctx, args)
	case "explain":
		return c.Explain(ctx, args)
	case "snapshot":
		return c.Snapshot(ctx, args)
	case "ensure_consumer":
		cg, _ := args["consumer_group"].(string)
		pr, _ := args["principal"].(string)
		return c.EnsureConsumer(ctx, cg, pr, ns, ks)
	case "subscribe":
		return c.SubscribeBatch(ctx, args)
	case "checkpoint":
		return c.Checkpoint(ctx, args)
	case "get_checkpoints":
		cg, _ := args["consumer_group"].(string)
		return c.GetCheckpoints(ctx, cg, ns, ks)
	default:
		return stratadb.CallResult{}, &stratadb.StrataError{Kind: "InvalidArgument", Reason: "UNKNOWN_OP", Message: fmt.Sprintf("unsupported op %q", op), Attempts: 1}
	}
}

func parseTypedElements(raw any) ([]stratadb.KeyElement, error) {
	arr, ok := raw.([]any)
	if !ok {
		return nil, &stratadb.StrataError{Kind: "InvalidArgument", Reason: "MISSING_ELEMENTS", Message: "missing elements array", Attempts: 1}
	}
	out := make([]stratadb.KeyElement, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, &stratadb.StrataError{Kind: "InvalidArgument", Reason: "BAD_ELEMENT", Message: "element must be object", Attempts: 1}
		}
		ty, _ := m["type"].(string)
		el, err := parseOneElement(ty, m["value"])
		if err != nil {
			return nil, err
		}
		out = append(out, el)
	}
	return out, nil
}

func parseOneElement(ty string, val any) (stratadb.KeyElement, error) {
	switch ty {
	case "null":
		return stratadb.KeyElement{Type: "null"}, nil
	case "bool":
		b, _ := val.(bool)
		return stratadb.KeyElement{Type: "bool", Bool: b}, nil
	case "string":
		s, _ := val.(string)
		return stratadb.KeyElement{Type: "string", Str: s}, nil
	case "bytes":
		s, _ := val.(string)
		b, err := hex.DecodeString(s)
		if err != nil {
			return stratadb.KeyElement{}, &stratadb.StrataError{Kind: "InvalidArgument", Reason: "BAD_HEX", Message: err.Error(), Attempts: 1}
		}
		return stratadb.KeyElement{Type: "bytes", Bytes: b}, nil
	case "int64", "timestamp":
		i, err := parseInt64(val)
		if err != nil {
			return stratadb.KeyElement{}, err
		}
		return stratadb.KeyElement{Type: ty, Int64: i}, nil
	case "uint64":
		u, err := parseUint64(val)
		if err != nil {
			return stratadb.KeyElement{}, err
		}
		return stratadb.KeyElement{Type: "uint64", Uint64: u}, nil
	case "float64":
		if s, ok := val.(string); ok && strings.EqualFold(s, "NaN") {
			return stratadb.KeyElement{Type: "float64", Float64: math.NaN()}, nil
		}
		f, _ := val.(float64)
		return stratadb.KeyElement{Type: "float64", Float64: f}, nil
	case "uuid":
		s, _ := val.(string)
		return stratadb.KeyElement{Type: "uuid", Str: s}, nil
	default:
		return stratadb.KeyElement{}, &stratadb.StrataError{Kind: "InvalidArgument", Reason: "UNKNOWN_TYPE", Message: ty, Attempts: 1}
	}
}

func parseInt64(val any) (int64, error) {
	switch v := val.(type) {
	case float64:
		return int64(v), nil
	case string:
		return strconv.ParseInt(v, 10, 64)
	default:
		return 0, &stratadb.StrataError{Kind: "InvalidArgument", Reason: "BAD_INT64", Message: "invalid int64", Attempts: 1}
	}
}

func parseUint64(val any) (uint64, error) {
	switch v := val.(type) {
	case float64:
		return uint64(v), nil
	case string:
		return strconv.ParseUint(v, 10, 64)
	default:
		return 0, &stratadb.StrataError{Kind: "InvalidArgument", Reason: "BAD_UINT64", Message: "invalid uint64", Attempts: 1}
	}
}
