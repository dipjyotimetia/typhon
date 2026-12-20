package interp

import (
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// A single-pass JSON scanner for captures. Resolving a JSON pointer used to
// decode the whole document into a tree of maps (three times per capture:
// the envelope as a tree, the envelope as a struct, then the body), which
// was 40% of the generator's CPU in a journey with a capture per step
// (campaign P5). The scanner validates the document as encoding/json does
// (exactly one value, the same grammar and nesting limit) and records where
// the pointer's value is, without building anything; only an object or
// array that is itself captured is decoded. Duplicate keys resolve to the
// last one, as decoding into a map does.

// maxJSONDepth is encoding/json's nesting limit.
const maxJSONDepth = 10000

// scan modes for an object's members.
const (
	modeSkip     = iota // validate only
	modeFind            // the value is on the pointer's path
	modeEnvelope        // the adapter envelope: find "body", check "headers"
)

type jscan struct {
	b     []byte
	depth int

	// Pointer lookup (modeFind): tokens, their array indexes (-1 when the
	// token cannot index an array) and the value found.
	toks   []string
	idx    []int
	found  bool
	fs, fe int

	// Envelope (modeEnvelope).
	body0, body1 int // span of the last "body" member's value; body1 0 when absent
	headersBad   bool
}

func isJSONSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func (s *jscan) ws(i int) int {
	for i < len(s.b) && isJSONSpace(s.b[i]) {
		i++
	}
	return i
}

// document validates s.b as one JSON value with optional surrounding
// whitespace. mode applies to the top-level value when it is an object (or
// array, for modeFind).
func (s *jscan) document(mode int) bool {
	i := s.ws(0)
	var e int
	var ok bool
	switch mode {
	case modeFind:
		e, ok = s.find(i, 0)
	case modeEnvelope:
		if i < len(s.b) && s.b[i] == '{' {
			e, ok = s.object(i, modeEnvelope, 0)
		} else {
			e, ok = s.skip(i)
		}
	default:
		e, ok = s.skip(i)
	}
	return ok && s.ws(e) == len(s.b)
}

// skip validates the value at i and returns where it ends.
func (s *jscan) skip(i int) (int, bool) {
	if i >= len(s.b) {
		return i, false
	}
	switch c := s.b[i]; {
	case c == '{':
		return s.object(i, modeSkip, 0)
	case c == '[':
		return s.array(i, modeSkip, 0)
	case c == '"':
		e, _, ok := s.str(i)
		return e, ok
	case c == 't':
		return s.lit(i, "true")
	case c == 'f':
		return s.lit(i, "false")
	case c == 'n':
		return s.lit(i, "null")
	case c == '-' || (c >= '0' && c <= '9'):
		return s.num(i)
	}
	return i, false
}

// find validates the value at i, which is on the pointer's path after
// level tokens, and records the pointer's value when it is found.
func (s *jscan) find(i, level int) (int, bool) {
	if level == len(s.toks) {
		e, ok := s.skip(i)
		if ok {
			s.found, s.fs, s.fe = true, i, e
		}
		return e, ok
	}
	if i < len(s.b) {
		switch s.b[i] {
		case '{':
			return s.object(i, modeFind, level)
		case '[':
			return s.array(i, modeFind, level)
		}
	}
	return s.skip(i)
}

func (s *jscan) object(i, mode, level int) (int, bool) {
	s.depth++
	if s.depth > maxJSONDepth {
		return i, false
	}
	b := s.b
	i = s.ws(i + 1)
	if i < len(b) && b[i] == '}' {
		s.depth--
		return i + 1, true
	}
	for {
		if i >= len(b) || b[i] != '"' {
			return i, false
		}
		k0 := i
		ke, esc, ok := s.str(i)
		if !ok {
			return ke, false
		}
		i = s.ws(ke)
		if i >= len(b) || b[i] != ':' {
			return i, false
		}
		i = s.ws(i + 1)
		var e int
		switch {
		case mode == modeFind && keyIs(b[k0:ke], esc, s.toks[level]):
			// A later duplicate replaces the earlier value, as in a map.
			s.found = false
			e, ok = s.find(i, level+1)
		case mode == modeEnvelope && keyFold(b[k0:ke], esc, "body"):
			e, ok = s.skip(i)
			s.body0, s.body1 = i, e
		case mode == modeEnvelope && keyFold(b[k0:ke], esc, "headers"):
			e, ok = s.skip(i)
			if ok && b[i] != '{' && b[i] != 'n' {
				s.headersBad = true
			}
		default:
			e, ok = s.skip(i)
		}
		if !ok {
			return e, false
		}
		i = s.ws(e)
		if i >= len(b) {
			return i, false
		}
		switch b[i] {
		case ',':
			i = s.ws(i + 1)
		case '}':
			s.depth--
			return i + 1, true
		default:
			return i, false
		}
	}
}

func (s *jscan) array(i, mode, level int) (int, bool) {
	s.depth++
	if s.depth > maxJSONDepth {
		return i, false
	}
	b := s.b
	i = s.ws(i + 1)
	if i < len(b) && b[i] == ']' {
		s.depth--
		return i + 1, true
	}
	want := -1
	if mode == modeFind {
		want = s.idx[level]
	}
	for n := 0; ; n++ {
		var e int
		var ok bool
		if n == want {
			e, ok = s.find(i, level+1)
		} else {
			e, ok = s.skip(i)
		}
		if !ok {
			return e, false
		}
		i = s.ws(e)
		if i >= len(b) {
			return i, false
		}
		switch b[i] {
		case ',':
			i = s.ws(i + 1)
		case ']':
			s.depth--
			return i + 1, true
		default:
			return i, false
		}
	}
}

// str validates the string at i (b[i] is '"') and returns the index after
// its closing quote. esc reports a backslash or a non-ASCII byte, which
// need decoding to compare or return the string.
func (s *jscan) str(i int) (end int, esc bool, ok bool) {
	b := s.b
	for i++; i < len(b); i++ {
		for i < len(b) && plainByte[b[i]] {
			i++
		}
		if i >= len(b) {
			break
		}
		c := b[i]
		switch {
		case c == '"':
			return i + 1, esc, true
		case c == '\\':
			esc = true
			i++
			if i >= len(b) {
				return i, esc, false
			}
			switch b[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			case 'u':
				if i+4 >= len(b) {
					return i, esc, false
				}
				for _, h := range b[i+1 : i+5] {
					if !isHex(h) {
						return i, esc, false
					}
				}
				i += 4
			default:
				return i, esc, false
			}
		case c < 0x20:
			return i, esc, false
		case c >= utf8.RuneSelf:
			esc = true
		}
	}
	return i, esc, false
}

// plainByte marks the bytes a JSON string holds as they are: not a quote,
// a backslash, a control character or part of a multi-byte character.
var plainByte = func() (t [256]bool) {
	for c := 0x20; c < utf8.RuneSelf; c++ {
		t[c] = c != '"' && c != '\\'
	}
	return t
}()

func isHex(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func (s *jscan) lit(i int, word string) (int, bool) {
	if len(s.b)-i < len(word) || string(s.b[i:i+len(word)]) != word {
		return i, false
	}
	return i + len(word), true
}

// num validates -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)? at i.
func (s *jscan) num(i int) (int, bool) {
	b := s.b
	if b[i] == '-' {
		i++
	}
	if i >= len(b) {
		return i, false
	}
	switch {
	case b[i] == '0':
		i++
	case b[i] >= '1' && b[i] <= '9':
		for i++; i < len(b) && b[i] >= '0' && b[i] <= '9'; i++ {
		}
	default:
		return i, false
	}
	if i < len(b) && b[i] == '.' {
		i++
		d := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == d {
			return i, false
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		d := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == d {
			return i, false
		}
	}
	return i, true
}

// keyIs reports whether the quoted key q equals tok after decoding.
func keyIs(q []byte, esc bool, tok string) bool {
	if !esc {
		return string(q[1:len(q)-1]) == tok
	}
	return string(unquoteJSON(q)) == tok
}

// keyFold is keyIs with encoding/json's case-insensitive field matching.
func keyFold(q []byte, esc bool, name string) bool {
	if !esc {
		return strings.EqualFold(string(q[1:len(q)-1]), name)
	}
	return strings.EqualFold(string(unquoteJSON(q)), name)
}

// unquoteJSON decodes a valid JSON string literal q (quotes included) as
// encoding/json does, invalid UTF-8 and lone surrogates becoming U+FFFD.
// A literal without escapes or non-ASCII bytes is returned as a subslice.
func unquoteJSON(q []byte) []byte {
	in := q[1 : len(q)-1]
	plain := 0
	for plain < len(in) && in[plain] != '\\' && in[plain] < utf8.RuneSelf {
		plain++
	}
	if plain == len(in) {
		return in
	}
	out := make([]byte, 0, len(in)+2*utf8.UTFMax)
	for i := 0; i < len(in); {
		j := i
		for j < len(in) && plainByte[in[j]] {
			j++
		}
		out = append(out, in[i:j]...)
		if i = j; i >= len(in) {
			break
		}
		c := in[i]
		switch {
		case c == '\\':
			i++
			switch in[i] {
			case 'b':
				out = append(out, '\b')
			case 'f':
				out = append(out, '\f')
			case 'n':
				out = append(out, '\n')
			case 'r':
				out = append(out, '\r')
			case 't':
				out = append(out, '\t')
			case 'u':
				r := hex4(in[i+1 : i+5])
				i += 4
				if utf16.IsSurrogate(r) {
					r2 := rune(-1)
					if i+6 < len(in) && in[i+1] == '\\' && in[i+2] == 'u' {
						r2 = hex4(in[i+3 : i+7])
					}
					if dec := utf16.DecodeRune(r, r2); dec != utf8.RuneError {
						i += 6
						out = utf8.AppendRune(out, dec)
						break
					}
					r = utf8.RuneError
				}
				out = utf8.AppendRune(out, r)
			default: // '"', '\\', '/'
				out = append(out, in[i])
			}
			i++
		case c < utf8.RuneSelf:
			out = append(out, c)
			i++
		default:
			r, size := utf8.DecodeRune(in[i:])
			i += size
			out = utf8.AppendRune(out, r)
		}
	}
	return out
}

func hex4(h []byte) rune {
	var r rune
	for _, c := range h {
		switch {
		case c >= '0' && c <= '9':
			c -= '0'
		case c >= 'a' && c <= 'f':
			c = c - 'a' + 10
		default:
			c = c - 'A' + 10
		}
		r = r<<4 | rune(c)
	}
	return r
}

// pointerSpan validates doc and finds the value at pointer (RFC 6901).
// found is false when doc is not one valid JSON document or the pointer
// does not resolve.
func pointerSpan(doc []byte, pointer string) (s jscan, found bool) {
	s.b = doc
	if pointer != "" {
		if pointer[0] != '/' {
			return s, false
		}
		for raw := range strings.SplitSeq(pointer[1:], "/") {
			tok := unescapeToken(raw)
			s.toks = append(s.toks, tok)
			s.idx = append(s.idx, arrayIndex(tok))
		}
	}
	if !s.document(modeFind) {
		return s, false
	}
	return s, s.found
}

// arrayIndex is tok as an array index, as stepJSON reads it, or -1.
func arrayIndex(tok string) int {
	if len(tok) > 1 && tok[0] == '0' {
		return -1
	}
	n, err := strconv.Atoi(tok)
	if err != nil || n < 0 {
		return -1
	}
	return n
}

// jsonPointer resolves pointer in doc and returns the value as text: a
// string unquoted, a number as written, true/false, "" for null, and an
// object or array re-encoded compactly with sorted keys.
func jsonPointer(doc []byte, pointer string) (string, bool) {
	s, ok := pointerSpan(doc, pointer)
	if !ok {
		return "", false
	}
	v := doc[s.fs:s.fe]
	switch v[0] {
	case '"':
		return string(unquoteJSON(v)), true
	case 't', 'f':
		return string(v), true
	case 'n':
		return "", true
	case '{', '[':
		tree, ok := decodeJSONNumbers(v)
		if !ok {
			return "", false
		}
		return stringify(tree)
	default:
		return json.Number(v).String(), true
	}
}

// envelopeBody returns an adapter envelope's body: the "body" member's
// string unquoted, or its JSON text when it is not a string. raw itself is
// the body when raw is not an envelope (not a JSON object, or one whose
// "headers" is not an object) or has no body.
func envelopeBody(raw []byte) []byte {
	s := jscan{b: raw}
	if !s.document(modeEnvelope) || s.headersBad || s.body1 == 0 {
		return raw
	}
	v := raw[s.body0:s.body1]
	if v[0] == '"' {
		return unquoteJSON(v)
	}
	return v
}
