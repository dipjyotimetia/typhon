package interp

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

// The decoding implementation the scanner replaced, kept as the reference
// for TestPointerScannerMatchesDecoder and FuzzCapturePointer.

func refCapturePointer(raw []byte, pointer string) (string, bool) {
	if v, ok := refJSONPointer(raw, pointer); ok {
		return v, true
	}
	body, ok := refBodyValue(raw)
	if !ok {
		return "", false
	}
	if rest, under := strings.CutPrefix(pointer, "/body"); under && (rest == "" || rest[0] == '/') {
		if rest == "" {
			return body, true
		}
		pointer = rest
	}
	return refJSONPointer([]byte(body), pointer)
}
func refJSONPointer(doc []byte, pointer string) (string, bool) {
	cur, ok := decodeJSONNumbers(doc)
	if !ok {
		return "", false
	}
	if pointer == "" {
		return stringify(cur)
	}
	if pointer[0] != '/' {
		return "", false
	}
	i := 1
	for {
		j := i
		for j < len(pointer) && pointer[j] != '/' {
			j++
		}
		tok := unescapeToken(pointer[i:j])
		next, ok := refStepJSON(cur, tok)
		if !ok {
			return "", false
		}
		cur = next
		if j >= len(pointer) {
			break
		}
		i = j + 1
	}
	return stringify(cur)
}
func refStepJSON(cur any, tok string) (any, bool) {
	switch node := cur.(type) {
	case map[string]any:
		v, ok := node[tok]
		return v, ok
	case []any:
		if len(tok) > 1 && tok[0] == '0' {
			return nil, false
		}
		idx, err := strconv.Atoi(tok)
		if err != nil || idx < 0 || idx >= len(node) {
			return nil, false
		}
		return node[idx], true
	default:
		return nil, false
	}
}
func refBodyValue(raw []byte) (string, bool) {
	var env refEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return string(raw), true
	}
	if len(env.Body) == 0 {
		return string(raw), true
	}
	if env.Body[0] == '"' {
		var s string
		if err := json.Unmarshal(env.Body, &s); err != nil {
			return "", false
		}
		return s, true
	}
	return string(env.Body), true
}

type refEnvelope struct {
	Headers map[string]any  `json:"headers"`
	Body    json.RawMessage `json:"body"`
	Status  json.RawMessage `json:"status"`
}

var scannerDocs = []string{
	`{"status":200,"headers":{"A":"b"},"body":"{\"token\":\"t1\",\"n\":12345678901234567890,\"a\":[1,{\"x\":\"y\"}],\"o\":{\"b\":2,\"a\":1}}"}`,
	`{"status":200,"body":{"token":"obj"}}`,
	`{"status":200,"body":"not json <html>"}`,
	`{"status":200,"headers":"bad","body":"{\"token\":\"x\"}"}`,
	`{"Body":"{\"token\":\"folded\"}"}`,
	`{"body":"{\"a\":1}","BODY":"{\"a\":2}"}`,
	`{"body":null}`,
	`{"body":""}`,
	`{"headers":null,"body":"{\"a\":\"\\u00e9\\ud83d\\ude00\\ud800x\\udc00\"}"}`,
	`{"a":1,"a":{"b":2}}`,
	`{"a":{"b":2},"a":1}`,
	`{"a":{"b":2},"a":{"c":3}}`,
	`[0,[1,2],{"k":"v"}]`,
	`{"a":[1,2]} trailing`,
	`{"a":1}{"a":2}`,
	`{"a":1.50e+3,"b":-0,"c":true,"d":false,"e":null}`,
	`{"a":01}`, `{"a":1.}`, `{"a":.5}`, `{"a":1e}`, `{"a":-}`, `{"a":tru}`,
	`{"a":"\x01"}`, `{"a":"\q"}`, `{"a":"\u12"}`, `{"a" 1}`, `{"a":1,}`, `[1,]`, `{,}`, ``, `   `,
	`{"k\/ey":1,"k~1x":2,"t~0":3,"":4,"é":5,"\u00e9":6}`,
	"{\"bad\xffutf\":\"v\xfe\"}",
	`{"body":"[1,2,{\"next\":\"/p?page=3\"}]","status":200}`,
	`"just a string"`, `12`, `null`, `{"a":{"b":{"c":[[[{"d":"deep"}]]]}}}`,
}

var scannerPointers = []string{
	"", "/", "/status", "/headers", "/headers/A", "/body", "/body/token", "/token", "/n", "/a", "/a/0", "/a/1", "/a/1/x",
	"/a/01", "/a/+1", "/a/-0", "/a/2", "/o", "/a/b", "/a/c", "/0", "/1/1", "/2/k", "/k~1ey", "/k~01x", "/t~0", "/é",
	"/bad\xffutf", "/2/next", "/next", "/b", "/c", "/d", "/e", "token", "/a/b/c/0/0/0/d",
}

func TestPointerScannerMatchesDecoder(t *testing.T) {
	for _, doc := range scannerDocs {
		for _, p := range scannerPointers {
			gv, gok := capturePointer([]byte(doc), p)
			wv, wok := refCapturePointer([]byte(doc), p)
			if gv != wv || gok != wok {
				t.Errorf("capturePointer(%q, %q) = %q %v, decoder %q %v", doc, p, gv, gok, wv, wok)
			}
		}
		gb := string(envelopeBody([]byte(doc)))
		if wb, ok := refBodyValue([]byte(doc)); ok && gb != wb {
			t.Errorf("body(%q) = %q, decoder %q", doc, gb, wb)
		}
	}
	// Deep nesting past encoding/json's limit is refused by both.
	deep := []byte(strings.Repeat("[", maxJSONDepth+1) + strings.Repeat("]", maxJSONDepth+1))
	if _, ok := jsonPointer(deep, ""); ok {
		t.Error("nesting past the limit accepted")
	}
	ok := strings.Repeat("[", maxJSONDepth) + strings.Repeat("]", maxJSONDepth)
	if _, found := jsonPointer([]byte(ok), "/0"); !found {
		t.Error("nesting at the limit refused")
	}
}

func FuzzCapturePointer(f *testing.F) {
	for _, d := range scannerDocs {
		f.Add(d, "/a")
		f.Add(d, "/body/token")
	}
	f.Fuzz(func(t *testing.T, doc, p string) {
		gv, gok := capturePointer([]byte(doc), p)
		wv, wok := refCapturePointer([]byte(doc), p)
		if gv != wv || gok != wok {
			t.Fatalf("capturePointer(%q, %q) = %q %v, decoder %q %v", doc, p, gv, gok, wv, wok)
		}
		if wb, ok := refBodyValue([]byte(doc)); ok {
			if gb := string(envelopeBody([]byte(doc))); gb != wb {
				t.Fatalf("body(%q) = %q, decoder %q", doc, gb, wb)
			}
		}
	})
}
