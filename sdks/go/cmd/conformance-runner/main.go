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

func handle(req runnerReq, clientPtr **stratadb.Client) (runnerResp, bool) {
	args := req.Args
	if args == nil {
		args = map[string]any{}
	}
	ctx := context.Background()
	switch req.Op {
	case "configure":
		baseURL, _ := args["base_url"].(string)
		ns, _ := args["namespace"].(string)
		ks, _ := args["keyspace"].(string)
		maxRetries := 3
		if f, ok := args["max_retries"].(float64); ok {
			maxRetries = int(f)
		}
		*clientPtr = stratadb.NewClient(stratadb.ClientConfig{
			BaseURL:    baseURL,
			Namespace:  ns,
			Keyspace:   ks,
			MaxRetries: maxRetries,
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
	case "close":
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
	switch op {
	case "health":
		return c.Health(ctx)
	case "get_routing":
		return c.GetRouting(ctx)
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
	case "scan":
		return c.Scan(ctx, args)
	case "explain":
		return c.Explain(ctx, args)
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
