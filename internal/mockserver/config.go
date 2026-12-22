package mockserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/goccy/go-yaml"

	"github.com/dipjyotimetia/typhon/internal/admission"
)

// Duration is a time.Duration written as text ("15ms", "1.5s") in config
// files.
type Duration time.Duration

// UnmarshalText parses a Go duration string.
func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(strings.TrimSpace(string(b)))
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalText writes the duration as Go duration text.
func (d Duration) MarshalText() ([]byte, error) { return []byte(time.Duration(d).String()), nil }

// Latency is an endpoint's service-time distribution.
//
//	fixed:     every request takes fixed
//	uniform:   drawn evenly from [min, max]
//	lognormal: median and p99 set the shape (a long right tail, like real
//	           services); max caps the draw (default 20 x p99)
//	mixture:   each request draws from one of components, picked by
//	           weight (a multi-modal service: a fast path and a slow one)
type Latency struct {
	Kind   string   `json:"kind" yaml:"kind"`
	Fixed  Duration `json:"fixed,omitempty" yaml:"fixed,omitempty"`
	Min    Duration `json:"min,omitempty" yaml:"min,omitempty"`
	Max    Duration `json:"max,omitempty" yaml:"max,omitempty"`
	Median Duration `json:"median,omitempty" yaml:"median,omitempty"`
	P99    Duration `json:"p99,omitempty" yaml:"p99,omitempty"`
	// Components are the mixture kind's parts. Weights are relative: they
	// need not sum to 1.
	Components []Component `json:"components,omitempty" yaml:"components,omitempty"`
}

// Component is one part of a mixture latency.
type Component struct {
	Weight  float64 `json:"weight" yaml:"weight"`
	Latency Latency `json:"latency" yaml:"latency"`
}

// Capacity is an endpoint's finite capacity: at most Workers requests are
// served at once, up to Queue more wait for a worker, and any beyond that
// are rejected at once with OverflowStatus. Off when absent: every request
// is served at once.
type Capacity struct {
	Workers int `json:"workers" yaml:"workers"`
	Queue   int `json:"queue,omitempty" yaml:"queue,omitempty"`
	// OverflowStatus is the HTTP status of a rejected request (default
	// 503). gRPC answers RESOURCE_EXHAUSTED; a WebSocket message an error
	// frame.
	OverflowStatus int `json:"overflowStatus,omitempty" yaml:"overflowStatus,omitempty"`
	// QueueTimeout, when set, rejects a request that has waited this long
	// for a worker.
	QueueTimeout Duration `json:"queueTimeout,omitempty" yaml:"queueTimeout,omitempty"`
	// Contention, when set, makes the service time grow with the share of
	// workers busy (see Contention).
	Contention *Contention `json:"contention,omitempty" yaml:"contention,omitempty"`
}

// Contention stretches each service time by 1 + Factor x u^Exponent,
// where u is the share of the endpoint's workers busy (this request
// included) when it gets one: locks, caches and a database pool shared by
// the requests in service make each slower as more run at once, so
// latency bends well before the queue fills. Factor 1, exponent 2: +25%
// at half the workers, x2 with all busy.
type Contention struct {
	Factor   float64 `json:"factor" yaml:"factor"`
	Exponent float64 `json:"exponent" yaml:"exponent"`
}

// maxContentionFactor bounds Contention.Factor: with every worker busy a
// request then takes 1001 times as long, past any service worth mocking.
const maxContentionFactor = 1000

// scale is d x f, at most the longest Duration: past it the conversion
// would wrap round to a negative time.
func scale(d time.Duration, f float64) time.Duration {
	v := float64(d) * f
	if v >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(v)
}

// stretch is the multiplier at utilisation u.
func (c *Contention) stretch(u float64) float64 {
	return 1 + c.Factor*math.Pow(u, c.Exponent)
}

func (c *Capacity) validate() error {
	if c == nil {
		return nil
	}
	if c.Workers < 1 {
		return errors.New("workers must be at least 1")
	}
	if c.Queue < 0 {
		return errors.New("queue must not be negative")
	}
	if c.OverflowStatus != 0 && (c.OverflowStatus < 400 || c.OverflowStatus > 599) {
		return errors.New("overflowStatus must be 4xx or 5xx")
	}
	if c.QueueTimeout < 0 {
		return errors.New("queueTimeout must not be negative")
	}
	if k := c.Contention; k != nil {
		if !(k.Factor >= 0) || k.Factor > maxContentionFactor {
			return fmt.Errorf("contention.factor must be within 0..%d", maxContentionFactor)
		}
		if !(k.Exponent >= 1) || k.Exponent > 16 {
			return errors.New("contention.exponent must be within 1..16")
		}
	}
	return nil
}

// z99 is the standard normal quantile at 0.99.
const z99 = 2.3263478740408408

func (l Latency) validate() error {
	if l.Kind != "mixture" && len(l.Components) > 0 {
		return errors.New("components need kind mixture")
	}
	switch l.Kind {
	case "", "fixed":
		if l.Fixed < 0 {
			return errors.New("fixed must not be negative")
		}
	case "uniform":
		if l.Min < 0 || l.Max < l.Min {
			return errors.New("uniform needs 0 <= min <= max")
		}
	case "lognormal":
		if l.Median <= 0 || l.P99 < l.Median {
			return errors.New("lognormal needs 0 < median <= p99")
		}
		if l.Max != 0 && l.Max < l.P99 {
			return errors.New("lognormal max must be at least p99")
		}
	case "mixture":
		if len(l.Components) == 0 {
			return errors.New("mixture needs components")
		}
		for i, c := range l.Components {
			if !(c.Weight > 0) || math.IsInf(c.Weight, 0) {
				return fmt.Errorf("mixture component %d: weight must be positive", i)
			}
			if c.Latency.Kind == "mixture" {
				return fmt.Errorf("mixture component %d: mixtures do not nest", i)
			}
			if err := c.Latency.validate(); err != nil {
				return fmt.Errorf("mixture component %d: %w", i, err)
			}
		}
	default:
		return fmt.Errorf("kind %q: want fixed, uniform, lognormal or mixture", l.Kind)
	}
	return nil
}

// draw takes one service time from r. A mixture first picks a component
// by weight, then draws from it.
func (l Latency) draw(r *rand.Rand) time.Duration {
	if l.Kind == "mixture" && len(l.Components) > 0 {
		var total float64
		for _, c := range l.Components {
			total += c.Weight
		}
		p := r.Float64() * total
		pick := l.Components[len(l.Components)-1].Latency
		for _, c := range l.Components {
			if p < c.Weight {
				pick = c.Latency
				break
			}
			p -= c.Weight
		}
		return pick.sample(r.Float64(), r.NormFloat64())
	}
	return l.sample(r.Float64(), r.NormFloat64())
}

// cdf is P(service time <= x) for a non-mixture kind.
func (l Latency) cdf(x float64) float64 {
	switch l.Kind {
	case "uniform":
		lo, hi := float64(l.Min), float64(l.Max)
		switch {
		case x < lo:
			return 0
		case x >= hi:
			return 1
		}
		return (x - lo) / (hi - lo)
	case "lognormal":
		ceiling := float64(l.Max)
		if ceiling == 0 {
			ceiling = 20 * float64(l.P99)
		}
		if x >= ceiling {
			return 1
		}
		if x <= 0 {
			return 0
		}
		sigma := math.Log(float64(l.P99)/float64(l.Median)) / z99
		if sigma == 0 {
			if x >= float64(l.Median) {
				return 1
			}
			return 0
		}
		return 0.5 * math.Erfc(-math.Log(x/float64(l.Median))/(sigma*math.Sqrt2))
	default:
		if x >= float64(l.Fixed) {
			return 1
		}
		return 0
	}
}

// mixtureQuantile inverts the mixture's CDF by bisection, to 1 µs.
func (l Latency) mixtureQuantile(q float64) time.Duration {
	var total, hi float64
	for _, c := range l.Components {
		total += c.Weight
		hi = math.Max(hi, float64(c.Latency.upper()))
	}
	cdf := func(x float64) float64 {
		var p float64
		for _, c := range l.Components {
			p += c.Weight / total * c.Latency.cdf(x)
		}
		return p
	}
	lo := 0.0
	for hi-lo > 1_000 {
		mid := (lo + hi) / 2
		if cdf(mid) >= q {
			hi = mid
		} else {
			lo = mid
		}
	}
	return time.Duration(hi)
}

// upper is the largest service time the kind can draw.
func (l Latency) upper() time.Duration {
	switch l.Kind {
	case "uniform":
		return l.Max.d()
	case "lognormal":
		if l.Max != 0 {
			return l.Max.d()
		}
		return 20 * l.P99.d()
	default:
		return l.Fixed.d()
	}
}

// sample draws one service time. u is uniform in [0,1) and n standard
// normal, so a seeded source gives a repeatable sequence.
func (l Latency) sample(u, n float64) time.Duration {
	switch l.Kind {
	case "uniform":
		return l.Min.d() + time.Duration(u*float64(l.Max-l.Min))
	case "lognormal":
		sigma := 0.0
		if l.P99 > l.Median {
			sigma = math.Log(float64(l.P99)/float64(l.Median)) / z99
		}
		v := float64(l.Median) * math.Exp(sigma*n)
		ceiling := float64(l.Max)
		if ceiling == 0 {
			ceiling = 20 * float64(l.P99)
		}
		return time.Duration(math.Min(v, ceiling))
	default:
		return l.Fixed.d()
	}
}

// Quantile is the distribution's q quantile (0 < q < 1), before the
// server's own overhead: what a report of this endpoint should come close
// to.
func (l Latency) Quantile(q float64) time.Duration {
	switch l.Kind {
	case "uniform":
		return l.Min.d() + time.Duration(q*float64(l.Max-l.Min))
	case "lognormal":
		sigma := 0.0
		if l.P99 > l.Median {
			sigma = math.Log(float64(l.P99)/float64(l.Median)) / z99
		}
		return time.Duration(float64(l.Median) * math.Exp(sigma*normQuantile(q)))
	case "mixture":
		return l.mixtureQuantile(q)
	default:
		return l.Fixed.d()
	}
}

func (d Duration) d() time.Duration { return time.Duration(d) }

// normQuantile is the standard normal inverse CDF (Acklam's approximation,
// relative error under 1.2e-9).
func normQuantile(p float64) float64 {
	a := [...]float64{-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02, 1.383577518672690e+02, -3.066479806614716e+01, 2.506628277459239e+00}
	b := [...]float64{-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02, 6.680131188771972e+01, -1.328068155288572e+01}
	c := [...]float64{-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00, -2.549732539343734e+00, 4.374664141464968e+00, 2.938163982698783e+00}
	d := [...]float64{7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e+00, 3.754408661907416e+00}
	const lo = 0.02425
	switch {
	case p <= 0:
		return math.Inf(-1)
	case p >= 1:
		return math.Inf(1)
	case p < lo:
		q := math.Sqrt(-2 * math.Log(p))
		return (((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q + c[5]) / ((((d[0]*q+d[1])*q+d[2])*q+d[3])*q + 1)
	case p > 1-lo:
		q := math.Sqrt(-2 * math.Log(1-p))
		return -(((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q + c[5]) / ((((d[0]*q+d[1])*q+d[2])*q+d[3])*q + 1)
	}
	q := p - 0.5
	r := q * q
	return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r + a[5]) * q / (((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r + 1)
}

// Endpoint is how one mocked operation behaves.
type Endpoint struct {
	Latency Latency `json:"latency" yaml:"latency"`
	// ErrorRate is the fraction of requests answered with an error
	// (ErrorStatus for HTTP; UNAVAILABLE for gRPC; an error frame for
	// WebSocket; a 503 for the Pub/Sub and Temporal APIs).
	ErrorRate float64 `json:"errorRate,omitempty" yaml:"errorRate,omitempty"`
	// ErrorStatus is the HTTP status of a scripted error (default 503).
	ErrorStatus int `json:"errorStatus,omitempty" yaml:"errorStatus,omitempty"`
	// Capacity, when set, limits how many requests the endpoint serves at
	// once (see Capacity). Off by default.
	Capacity *Capacity `json:"capacity,omitempty" yaml:"capacity,omitempty"`
	// Errors, when set, replaces ErrorRate and ErrorStatus with a mix of
	// error kinds, each at its own rate (see ErrorSpec).
	Errors []ErrorSpec `json:"errors,omitempty" yaml:"errors,omitempty"`
	// Burst, when set, multiplies the error rates inside recurring
	// windows, so errors come in bursts.
	Burst *Burst `json:"burst,omitempty" yaml:"burst,omitempty"`
}

// Listen holds the listen address of each protocol. An empty address
// turns that protocol off. Port 0 picks a free port.
type Listen struct {
	// HTTP serves the shop API, WebSocket chat, /metrics and /mock/*.
	HTTP string `json:"http" yaml:"http"`
	// HTTPS serves the same over TLS, with HTTP/2 (see TLSConf).
	HTTPS    string `json:"https,omitempty" yaml:"https,omitempty"`
	GRPC     string `json:"grpc" yaml:"grpc"`
	PubSub   string `json:"pubsub" yaml:"pubsub"`
	Temporal string `json:"temporal" yaml:"temporal"`
}

// Config is the whole mock server's behaviour.
type Config struct {
	// Seed makes latency and error draws repeatable; 0 seeds from the clock.
	Seed   uint64 `json:"seed" yaml:"seed"`
	Listen Listen `json:"listen" yaml:"listen"`
	// Endpoints is keyed by endpoint name (see EndpointNames). Endpoints
	// left out keep their defaults.
	Endpoints map[string]Endpoint `json:"endpoints" yaml:"endpoints"`
	// Subscriptions binds Pub/Sub subscription IDs to topic IDs. A publish
	// to a topic delivers to every subscription bound to it.
	Subscriptions map[string]string `json:"subscriptions" yaml:"subscriptions"`
	// QueueLimit bounds each Pub/Sub subscription's backlog; the oldest
	// message is dropped past it (default 100000).
	QueueLimit int `json:"queueLimit,omitempty" yaml:"queueLimit,omitempty"`

	// The sections below make the mock behave more like a production
	// service. Each is off when absent.

	// Pauses stall the whole server now and then (see Pauses).
	Pauses *Pauses `json:"pauses,omitempty" yaml:"pauses,omitempty"`
	// Warmup slows every endpoint after start and reset (see Warmup).
	Warmup *Warmup `json:"warmup,omitempty" yaml:"warmup,omitempty"`
	// Payload sizes product descriptions (see Payload).
	Payload *Payload `json:"payload,omitempty" yaml:"payload,omitempty"`
	// HTTP is the shop listener's connection behaviour (see HTTPConn).
	HTTP *HTTPConn `json:"http,omitempty" yaml:"http,omitempty"`
	// GRPC is the gRPC server's transport limits (see GRPCConn).
	GRPC *GRPCConn `json:"grpc,omitempty" yaml:"grpc,omitempty"`
	// WS is the WebSocket chat's session behaviour (see WSConn).
	WS *WSConn `json:"ws,omitempty" yaml:"ws,omitempty"`
	// TLS is the HTTPS listener's certificate and HTTP/2 settings, and
	// whether gRPC uses TLS too (see TLSConf).
	TLS *TLSConf `json:"tls,omitempty" yaml:"tls,omitempty"`
	// Auth makes tokens expire and adds POST /api/refresh (see Auth).
	Auth *Auth `json:"auth,omitempty" yaml:"auth,omitempty"`
	// PubSubDelivery makes Pub/Sub deliver at least once (see Delivery).
	PubSubDelivery *Delivery `json:"pubsub,omitempty" yaml:"pubsub,omitempty"`
	// Workflows makes Temporal workflows finish (see Workflows).
	Workflows *Workflows `json:"temporal,omitempty" yaml:"temporal,omitempty"`
}

// Endpoint names. Stats, /metrics and the config file use these.
const (
	EPLogin = "http.login"
	// EPRefresh is POST /api/refresh, served with the auth section.
	EPRefresh   = "http.refresh"
	EPProducts  = "http.products"
	EPProduct   = "http.product"
	EPCart      = "http.cart"
	EPCheckout  = "http.checkout"
	EPWSConnect = "ws.connect"
	EPWSMessage = "ws.message"
	// EPWSPush counts the messages the server pushed unasked (ws.push in
	// the config); it has no latency, errors or capacity.
	EPWSPush   = "ws.push"
	EPGRPCEcho = "grpc.echo"
	EPGRPCTalk = "grpc.talk"
	// EPGRPCFeed is one frame of the server-streaming Feed.
	EPGRPCFeed       = "grpc.feed"
	EPPubSubPublish  = "pubsub.publish"
	EPPubSubPull     = "pubsub.pull"
	EPTemporalStart  = "temporal.start"
	EPTemporalSignal = "temporal.signal"
	EPTemporalQuery  = "temporal.query"
)

// EndpointNames lists every endpoint the server mocks.
var EndpointNames = []string{
	EPLogin, EPRefresh, EPProducts, EPProduct, EPCart, EPCheckout,
	EPWSConnect, EPWSMessage, EPWSPush,
	EPGRPCEcho, EPGRPCTalk, EPGRPCFeed,
	EPPubSubPublish, EPPubSubPull,
	EPTemporalStart, EPTemporalSignal, EPTemporalQuery,
}

func lognormal(median, p99 time.Duration) Latency {
	return Latency{Kind: "lognormal", Median: Duration(median), P99: Duration(p99)}
}

// DefaultConfig is a small shop backend: fast reads, slower writes, a
// checkout that fails 1% of the time, and quick message brokers.
func DefaultConfig() Config {
	ms := time.Millisecond
	return Config{
		Seed: 1,
		Listen: Listen{
			HTTP:     ":8080",
			GRPC:     ":50051",
			PubSub:   ":8085",
			Temporal: ":7243",
		},
		Endpoints: map[string]Endpoint{
			EPLogin:          {Latency: lognormal(25*ms, 80*ms)},
			EPRefresh:        {Latency: lognormal(10*ms, 40*ms)},
			EPProducts:       {Latency: lognormal(12*ms, 45*ms)},
			EPProduct:        {Latency: lognormal(6*ms, 25*ms)},
			EPCart:           {Latency: lognormal(18*ms, 60*ms)},
			EPCheckout:       {Latency: lognormal(60*ms, 220*ms), ErrorRate: 0.01, ErrorStatus: 503},
			EPWSConnect:      {Latency: Latency{Kind: "fixed", Fixed: Duration(2 * ms)}},
			EPWSMessage:      {Latency: Latency{Kind: "uniform", Min: Duration(3 * ms), Max: Duration(9 * ms)}},
			EPGRPCEcho:       {Latency: lognormal(4*ms, 15*ms)},
			EPGRPCTalk:       {Latency: Latency{Kind: "uniform", Min: Duration(1 * ms), Max: Duration(5 * ms)}},
			EPGRPCFeed:       {Latency: Latency{Kind: "uniform", Min: Duration(1 * ms), Max: Duration(3 * ms)}},
			EPPubSubPublish:  {Latency: lognormal(3*ms, 12*ms)},
			EPPubSubPull:     {Latency: lognormal(4*ms, 15*ms)},
			EPTemporalStart:  {Latency: lognormal(15*ms, 50*ms)},
			EPTemporalSignal: {Latency: lognormal(8*ms, 30*ms)},
			EPTemporalQuery:  {Latency: lognormal(5*ms, 20*ms)},
		},
		Subscriptions: map[string]string{
			"orders-audit": "orders",
			"payments-sub": "payments",
		},
		QueueLimit: 100_000,
	}
}

// LoadConfig reads a YAML or JSON file over DefaultConfig: fields and
// endpoints the file leaves out keep their defaults. Overrides (a
// command's flags) are applied before the result is validated.
func LoadConfig(path string, overrides ...func(*Config)) (Config, error) {
	cfg, err := readConfig(path)
	if err != nil {
		return cfg, err
	}
	for _, f := range overrides {
		f(&cfg)
	}
	return cfg, cfg.Validate()
}

func readConfig(path string) (Config, error) {
	cfg := DefaultConfig()
	if path == "" {
		return cfg, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	var file Config
	if err := yaml.UnmarshalWithOptions(raw, &file, yaml.Strict()); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	if file.Seed != 0 {
		cfg.Seed = file.Seed
	}
	if file.Listen != (Listen{}) {
		cfg.Listen = file.Listen
	}
	maps.Copy(cfg.Endpoints, file.Endpoints)
	if file.Subscriptions != nil {
		cfg.Subscriptions = file.Subscriptions
	}
	if file.QueueLimit != 0 {
		cfg.QueueLimit = file.QueueLimit
	}
	// The realism sections have no defaults: the file's, when present,
	// is used whole.
	if file.Pauses != nil {
		cfg.Pauses = file.Pauses
	}
	if file.Warmup != nil {
		cfg.Warmup = file.Warmup
	}
	if file.Payload != nil {
		cfg.Payload = file.Payload
	}
	if file.HTTP != nil {
		cfg.HTTP = file.HTTP
	}
	if file.GRPC != nil {
		cfg.GRPC = file.GRPC
	}
	if file.WS != nil {
		cfg.WS = file.WS
	}
	if file.TLS != nil {
		cfg.TLS = file.TLS
	}
	if file.Auth != nil {
		cfg.Auth = file.Auth
	}
	if file.PubSubDelivery != nil {
		cfg.PubSubDelivery = file.PubSubDelivery
	}
	if file.Workflows != nil {
		cfg.Workflows = file.Workflows
	}
	return cfg, nil
}

// Validate refuses unknown endpoints and impossible distributions.
func (c Config) Validate() error {
	names := make([]string, 0, len(c.Endpoints))
	for k := range c.Endpoints {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		if !slices.Contains(EndpointNames, k) {
			return fmt.Errorf("endpoint %q: unknown (known: %s)", k, strings.Join(EndpointNames, ", "))
		}
		e := c.Endpoints[k]
		if err := e.Latency.validate(); err != nil {
			return fmt.Errorf("endpoint %s latency: %w", k, err)
		}
		if e.ErrorRate < 0 || e.ErrorRate > 1 {
			return fmt.Errorf("endpoint %s: errorRate must be within 0..1", k)
		}
		if e.ErrorStatus != 0 && (e.ErrorStatus < 400 || e.ErrorStatus > 599) {
			return fmt.Errorf("endpoint %s: errorStatus must be 4xx or 5xx", k)
		}
		if err := e.Capacity.validate(); err != nil {
			return fmt.Errorf("endpoint %s capacity: %w", k, err)
		}
		if len(e.Errors) > 0 && (e.ErrorRate != 0 || e.ErrorStatus != 0) {
			return fmt.Errorf("endpoint %s: errors replaces errorRate and errorStatus; set one or the other", k)
		}
		if err := validateErrors(k, e.Errors); err != nil {
			return fmt.Errorf("endpoint %s %w", k, err)
		}
		if err := e.Burst.validate(); err != nil {
			return fmt.Errorf("endpoint %s burst: %w", k, err)
		}
		if k == EPWSPush && (e.ErrorRate != 0 || e.Capacity != nil || e.Burst != nil) {
			return fmt.Errorf("endpoint %s only counts pushed messages: it takes no errors, capacity or burst", k)
		}
	}
	if c.QueueLimit < 0 {
		return errors.New("queueLimit must not be negative")
	}
	for name, err := range map[string]error{
		"pauses": c.Pauses.validate(), "warmup": c.Warmup.validate(), "payload": c.Payload.validate(),
		"http": c.HTTP.validate(), "grpc": c.GRPC.validate(), "ws": c.WS.validate(),
		"tls": c.TLS.validate(c.Listen), "auth": c.Auth.validate(), "pubsub": c.PubSubDelivery.validate(),
		"temporal": c.Workflows.validate(),
	} {
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// JSON is the config as indented JSON, for /mock/config.
func (c Config) JSON() []byte {
	b, _ := json.MarshalIndent(c, "", "  ")
	return b
}

// behaviour draws service times and scripted errors. Each endpoint has
// its own seeded stream, derived from the config's seed and the endpoint's
// name, so one endpoint's sequence does not depend on how requests to the
// others interleave.
type behaviour struct {
	eps     map[string]Endpoint
	streams map[string]*stream
	limits  map[string]*admission.Limiter
	// seed is the resolved seed (the clock's when the config's is 0).
	seed uint64
	// legacy is each endpoint's errorRate failure; mixes its errors list.
	legacy map[string]*failure
	mixes  map[string]*errorMix
}

// stream is one endpoint's random source.
type stream struct {
	mu  sync.Mutex
	rng *rand.Rand
}

// streamSeed derives an endpoint's stream from the run's seed.
func streamSeed(seed uint64, ep string) (uint64, uint64) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(ep))
	return seed, h.Sum64()
}

func newBehaviour(c Config) *behaviour {
	seed := c.Seed
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}
	b := &behaviour{
		eps:     c.Endpoints,
		streams: make(map[string]*stream, len(c.Endpoints)),
		limits:  make(map[string]*admission.Limiter),
		seed:    seed,
		legacy:  make(map[string]*failure, len(c.Endpoints)),
		mixes:   make(map[string]*errorMix),
	}
	for name, e := range c.Endpoints {
		b.streams[name] = &stream{rng: rand.New(rand.NewPCG(streamSeed(seed, name)))}
		if e.Capacity != nil {
			b.limits[name] = admission.New(e.Capacity.Workers, e.Capacity.Queue, e.Capacity.QueueTimeout.d())
		}
		b.legacy[name] = newFailure(name, ErrorSpec{Kind: "status", Status: e.ErrorStatus, Rate: e.ErrorRate})
		if len(e.Errors) > 0 {
			m := &errorMix{rng: rand.New(rand.NewPCG(streamSeed(seed, name+"#errors")))}
			for _, spec := range e.Errors {
				m.list = append(m.list, newFailure(name, spec))
			}
			b.mixes[name] = m
		}
	}
	return b
}

// draw returns endpoint ep's service time for one request and whether the
// request is a scripted error.
func (b *behaviour) draw(ep string) (time.Duration, bool) {
	st := b.streams[ep]
	if st == nil {
		return 0, false
	}
	e := b.eps[ep]
	st.mu.Lock()
	d := e.Latency.draw(st.rng)
	f := st.rng.Float64()
	st.mu.Unlock()
	return d, e.ErrorRate > 0 && f < e.ErrorRate
}

// drawFailure draws ep's service time and its scripted error, if any,
// with error rates multiplied by factor (a burst). The latency stream
// draws exactly as draw does; an errors list draws from its own stream.
func (b *behaviour) drawFailure(ep string, factor float64) (time.Duration, *failure) {
	st := b.streams[ep]
	if st == nil {
		return 0, nil
	}
	e := b.eps[ep]
	st.mu.Lock()
	d := e.Latency.draw(st.rng)
	f := st.rng.Float64()
	st.mu.Unlock()
	if m := b.mixes[ep]; m != nil {
		return d, m.pick(factor)
	}
	if e.ErrorRate > 0 && f < e.ErrorRate*factor {
		return d, b.legacy[ep]
	}
	return d, nil
}

// overflowStatus is the HTTP status of a request ep's capacity rejected.
func (b *behaviour) overflowStatus(ep string) int {
	if c := b.eps[ep].Capacity; c != nil && c.OverflowStatus != 0 {
		return c.OverflowStatus
	}
	return 503
}
