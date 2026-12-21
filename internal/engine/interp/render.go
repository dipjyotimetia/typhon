package interp

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strconv"
	"strings"

	adapterv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/adapter/v1"
	planv1 "github.com/dipjyotimetia/typhon/gen/go/typhon/plan/v1"
	"github.com/dipjyotimetia/typhon/internal/syncmap"
)

// render writes template id into the capture arena. A template index past
// the table yields an empty payload. Crossing the capture limit fails.
func (s *Session) render(id uint32) bool {
	s.capture = s.capture[:0]
	plan := s.plan
	if plan == nil || int(id) >= len(plan.Templates) {
		return true
	}
	tmpl := plan.Templates[id]
	if tmpl == nil {
		return true
	}
	limit := s.limit
	for _, seg := range tmpl.Segments {
		if seg == nil || seg.Part == nil {
			continue
		}
		switch part := seg.Part.(type) {
		case *planv1.TemplateSegment_Literal:
			if !s.appendCapture(part.Literal, limit) {
				return false
			}
		case *planv1.TemplateSegment_Slot:
			if int(part.Slot) >= len(s.slots) {
				return false
			}
			v := s.slots[part.Slot]
			if seg.GetJsonEscape() {
				v = jsonEscape(v)
			}
			if !s.appendCaptureStr(v, limit) {
				return false
			}
		case *planv1.TemplateSegment_Secret:
			v, ok := s.secrets[part.Secret]
			if !ok {
				return false
			}
			if seg.GetJsonEscape() {
				v = jsonEscape(v)
			}
			if !s.appendCaptureStr(v, limit) {
				return false
			}
		}
	}
	return true
}

// SecretRefs lists the secret:// URIs the plan's templates reference, in
// first-use order, for the engine to resolve before the run.
func SecretRefs(plan *planv1.Plan) []string {
	var out []string
	seen := map[string]bool{}
	for _, t := range plan.GetTemplates() {
		for _, seg := range t.GetSegments() {
			if uri := seg.GetSecret(); uri != "" && !seen[uri] {
				seen[uri] = true
				out = append(out, uri)
			}
		}
	}
	return out
}

func (s *Session) appendCapture(b []byte, limit int) bool {
	if len(s.capture)+len(b) > limit {
		return false
	}
	s.capture = append(s.capture, b...)
	return true
}

func (s *Session) appendCaptureStr(v string, limit int) bool {
	if len(s.capture)+len(v) > limit {
		return false
	}
	s.capture = append(s.capture, v...)
	return true
}

func (s *Session) captureRules(ids []uint32) []*adapterv1.CaptureRule {
	if len(ids) == 0 || s.plan == nil {
		return nil
	}
	out := make([]*adapterv1.CaptureRule, 0, len(ids))
	for _, id := range ids {
		if int(id) >= len(s.plan.Captures) {
			continue
		}
		c := s.plan.Captures[id]
		if c == nil {
			continue
		}
		// The plan and adapter CaptureSource enums share numbers and
		// tokens (plantoken.TestPlanAndAdapterCaptureSourcesAgree).
		out = append(out, &adapterv1.CaptureRule{Source: adapterv1.CaptureSource(c.GetSource()), Rule: c.Rule})
	}
	return out
}

// capDoc is one outcome's capture payload, read by several captures. The
// body is extracted from the adapter envelope once and shared.
type capDoc struct {
	raw      []byte
	body     []byte
	bodyStr  string
	haveBody bool
	haveStr  bool
}

func newCapDoc(raw []byte) capDoc { return capDoc{raw: raw} }

// bodyBytes is the envelope's body (see envelopeBody).
func (d *capDoc) bodyBytes() []byte {
	if !d.haveBody {
		d.body = envelopeBody(d.raw)
		d.haveBody = true
	}
	return d.body
}

// bodyString is bodyBytes as a string, made once.
func (d *capDoc) bodyString() string {
	if !d.haveStr {
		d.bodyStr = string(d.bodyBytes())
		d.haveStr = true
	}
	return d.bodyStr
}

// applyCapture reads one plan capture from an outcome payload.
func applyCapture(c *planv1.Capture, raw []byte) (string, bool) {
	d := newCapDoc(raw)
	return d.apply(c)
}

// apply reads one plan capture from d.
func (d *capDoc) apply(c *planv1.Capture) (string, bool) {
	if c == nil {
		return "", false
	}
	switch c.GetSource() {
	case planv1.CaptureSource_CAPTURE_SOURCE_JSON_POINTER:
		return d.pointer(c.Rule)
	case planv1.CaptureSource_CAPTURE_SOURCE_HEADER:
		return headerValue(d.raw, c.Rule)
	case planv1.CaptureSource_CAPTURE_SOURCE_BODY:
		return d.bodyString(), true
	case planv1.CaptureSource_CAPTURE_SOURCE_REGEX:
		return regexValue(d, c.Rule)
	default:
		return "", false
	}
}

// capturePointer resolves a JSON pointer against an outcome; see
// capDoc.pointer.
func capturePointer(raw []byte, pointer string) (string, bool) {
	d := newCapDoc(raw)
	return d.pointer(pointer)
}

// pointer resolves a JSON pointer against an outcome. Adapters wrap
// responses in an envelope ({"status", "headers", "body"}) whose body is a
// string, so "/status" and "/headers/X" address the envelope, "/body/a/b"
// addresses field a.b of a JSON body, and any other pointer that the
// envelope does not hold is tried against the JSON body: "/token" finds the
// token in {"token": "..."}.
func (d *capDoc) pointer(pointer string) (string, bool) {
	if v, ok := jsonPointer(d.raw, pointer); ok {
		return v, true
	}
	body := d.bodyBytes()
	if rest, under := strings.CutPrefix(pointer, "/body"); under && (rest == "" || rest[0] == '/') {
		if rest == "" {
			return d.bodyString(), true
		}
		pointer = rest
	}
	return jsonPointer(body, pointer)
}

// maxRegexCache bounds the compiled capture patterns kept per process.
const maxRegexCache = 1024

var regexCache = syncmap.NewBoundedCache[string, *regexp.Regexp](maxRegexCache)

// regexValue matches a regular expression against the response body and
// returns its first capture group, or the whole match without one.
func regexValue(d *capDoc, rule string) (string, bool) {
	re, ok := regexCache.Load(rule)
	if !ok {
		r, err := regexp.Compile(rule)
		if err != nil {
			return "", false
		}
		re = r
		regexCache.Add(rule, r)
	}
	m := re.FindStringSubmatch(d.bodyString())
	if m == nil {
		return "", false
	}
	if len(m) > 1 {
		return m[1], true
	}
	return m[0], true
}

// decodeJSONNumbers decodes one JSON document, keeping numbers as
// json.Number so that integers past 2^53 keep their exact digits both when
// captured directly and when an enclosing object or array is re-marshalled.
// Like json.Unmarshal it rejects trailing data after the document.
func decodeJSONNumbers(doc []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	return v, true
}

func unescapeToken(tok string) string {
	tilde := false
	for i := 0; i < len(tok); i++ {
		if tok[i] == '~' {
			tilde = true
			break
		}
	}
	if !tilde {
		return tok
	}
	buf := make([]byte, 0, len(tok))
	for i := 0; i < len(tok); i++ {
		if tok[i] == '~' && i+1 < len(tok) {
			switch tok[i+1] {
			case '1':
				buf = append(buf, '/')
				i++
				continue
			case '0':
				buf = append(buf, '~')
				i++
				continue
			}
		}
		buf = append(buf, tok[i])
	}
	return string(buf)
}

type headerEnvelope struct {
	Headers map[string]any  `json:"headers"`
	Body    json.RawMessage `json:"body"`
	Status  json.RawMessage `json:"status"`
}

func headerValue(raw []byte, name string) (string, bool) {
	var env headerEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", false
	}
	for k, v := range env.Headers {
		if asciiFold(k, name) {
			return stringify(v)
		}
	}
	return "", false
}

func stringify(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", true
	case string:
		return x, true
	case bool:
		if x {
			return "true", true
		}
		return "false", true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	case json.Number:
		return x.String(), true
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return "", false
		}
		return string(b), true
	}
}

func asciiFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca := a[i]
		cb := b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// jsonEscape returns v escaped for the inside of a JSON string.
func jsonEscape(v string) string {
	if !needsJSONEscape(v) {
		return v
	}
	raw, _ := json.Marshal(v)
	return string(raw[1 : len(raw)-1])
}

func needsJSONEscape(v string) bool {
	for i := 0; i < len(v); i++ {
		c := v[i]
		if c < 0x20 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' || c >= 0x80 {
			return true
		}
	}
	return false
}
