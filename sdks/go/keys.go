package stratadb

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	TagNull           byte = 0x00
	TagBytes          byte = 0x01
	TagString         byte = 0x02
	TagIntZero        byte = 0x14
	TagUint64         byte = 0x1D
	TagFloat64        byte = 0x21
	TagFalse          byte = 0x26
	TagTrue           byte = 0x27
	TagUUID           byte = 0x30
	MaxEncodedKeySize      = 1024
)

// KeyElement represents one typed component of a StrataDB hierarchical key tuple.
type KeyElement struct {
	Type    string
	Bytes   []byte
	Str     string
	Int64   int64
	Uint64  uint64
	Float64 float64
	Bool    bool
}

// EncodeKeyTuple encodes key elements into canonical order-preserving bytes (`specs/formats.md` §2.2).
func EncodeKeyTuple(elements []KeyElement) ([]byte, error) {
	out := make([]byte, 0, len(elements)*16)
	for _, elem := range elements {
		var err error
		out, err = encodeElement(out, elem)
		if err != nil {
			return nil, err
		}
		if len(out) > MaxEncodedKeySize {
			return nil, &StrataError{
				Kind:    "LimitExceeded",
				Reason:  "KEY_TOO_LARGE",
				Message: fmt.Sprintf("encoded key length %d exceeds %d", len(out), MaxEncodedKeySize),
			}
		}
	}
	return out, nil
}

// ExclusivePrefixEnd returns the exclusive upper bound for a key prefix scan.
func ExclusivePrefixEnd(prefix []KeyElement) ([]byte, error) {
	encoded, err := EncodeKeyTuple(prefix)
	if err != nil {
		return nil, err
	}
	return append(encoded, 0xFF), nil
}

func encodeElement(out []byte, elem KeyElement) ([]byte, error) {
	switch elem.Type {
	case "null":
		return append(out, TagNull), nil
	case "bool":
		if elem.Bool {
			return append(out, TagTrue), nil
		}
		return append(out, TagFalse), nil
	case "bytes":
		return encodeEscaped(out, TagBytes, elem.Bytes), nil
	case "string":
		return encodeEscaped(out, TagString, []byte(elem.Str)), nil
	case "int64", "timestamp":
		return encodeFdbInt64(out, elem.Int64), nil
	case "uint64":
		if elem.Uint64 <= math.MaxInt64 {
			return encodeFdbInt64(out, int64(elem.Uint64)), nil
		}
		var be [8]byte
		binary.BigEndian.PutUint64(be[:], elem.Uint64)
		out = append(out, TagUint64)
		return append(out, be[:]...), nil
	case "float64":
		return encodeOrderedFloat64(out, elem.Float64)
	case "uuid":
		raw, err := ParseUUIDBytes(elem.Str)
		if err != nil {
			return nil, err
		}
		out = append(out, TagUUID)
		return append(out, raw[:]...), nil
	default:
		return nil, &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "UNKNOWN_ELEMENT_TYPE",
			Message: fmt.Sprintf("unknown key element type %q", elem.Type),
		}
	}
}

func encodeEscaped(out []byte, tag byte, raw []byte) []byte {
	out = append(out, tag)
	for _, b := range raw {
		if b == 0x00 {
			out = append(out, 0x00, 0xFF)
		} else {
			out = append(out, b)
		}
	}
	return append(out, 0x00)
}

func encodeFdbInt64(out []byte, v int64) []byte {
	if v == 0 {
		return append(out, TagIntZero)
	}
	var mag uint64
	if v > 0 {
		mag = uint64(v)
	} else {
		mag = uint64(-v)
	}
	var be [8]byte
	binary.BigEndian.PutUint64(be[:], mag)
	start := 0
	for start < 7 && be[start] == 0 {
		start++
	}
	byteLen := byte(8 - start)
	if v > 0 {
		out = append(out, TagIntZero+byteLen)
		return append(out, be[start:]...)
	}
	out = append(out, TagIntZero-byteLen)
	for i := start; i < 8; i++ {
		out = append(out, ^be[i])
	}
	return out
}

func encodeOrderedFloat64(out []byte, v float64) ([]byte, error) {
	if math.IsNaN(v) {
		return nil, &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "NAN_FLOAT",
			Message: "NaN is not allowed in key tuples",
		}
	}
	if v == 0 {
		v = 0.0
	}
	bits := math.Float64bits(v)
	var ordered uint64
	if bits&(1<<63) != 0 {
		ordered = ^bits
	} else {
		ordered = bits ^ (1 << 63)
	}
	var be [8]byte
	binary.BigEndian.PutUint64(be[:], ordered)
	out = append(out, TagFloat64)
	return append(out, be[:]...), nil
}

// ParseUUIDBytes parses a hyphenated or bare RFC 9562 UUID string into 16 big-endian bytes.
func ParseUUIDBytes(s string) ([16]byte, error) {
	var out [16]byte
	clean := strings.ReplaceAll(s, "-", "")
	if len(clean) != 32 {
		return out, &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "BAD_UUID",
			Message: fmt.Sprintf("invalid UUID %q", s),
		}
	}
	decoded, err := hex.DecodeString(clean)
	if err != nil {
		return out, &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "BAD_UUID",
			Message: err.Error(),
		}
	}
	copy(out[:], decoded)
	return out, nil
}

// GenerateUUIDv7 returns a chronological RFC 9562 UUIDv7 string using the provided UTC unix ms
// (or the current wall clock when nowMs <= 0).
func GenerateUUIDv7(nowMs int64) string {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	var buf [16]byte
	_, _ = rand.Read(buf[:])
	ts := uint64(nowMs)
	buf[0] = byte(ts >> 40)
	buf[1] = byte(ts >> 32)
	buf[2] = byte(ts >> 24)
	buf[3] = byte(ts >> 16)
	buf[4] = byte(ts >> 8)
	buf[5] = byte(ts)
	buf[6] = 0x70 | (buf[6] & 0x0F)
	buf[8] = 0x80 | (buf[8] & 0x3F)
	h := hex.EncodeToString(buf[:])
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[0:8], h[8:12], h[12:16], h[16:20], h[20:32])
}
