package bifrost

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// connectionCooldown belongs to one provider queue. Replacing the provider
// discards its state, including any probes against the previous endpoint.
type connectionCooldown struct {
	state atomic.Pointer[connectionState]
}

// Each transition publishes a fresh immutable state. An old request can only
// change the state it observed, even after a full failure/recovery cycle.
type connectionState struct {
	generation uint64
	failures   int32
	failedKey  string
	delay      time.Duration
	until      time.Time
	probing    bool
}

// blocked lets callers skip a busy provider before waiting for queue space.
// Workers check again because the state may have changed while queued.
func (c *connectionCooldown) blocked() bool {
	s := c.state.Load()
	return s != nil && (s.probing || time.Now().Before(s.until))
}

func (c *connectionCooldown) admit(now time.Time) (*connectionState, bool) {
	s := c.state.Load()
	if s == nil || s.until.IsZero() {
		return s, true
	}
	if s.probing || now.Before(s.until) {
		return nil, false
	}
	probe := *s
	probe.probing = true
	return &probe, c.state.CompareAndSwap(s, &probe)
}

func cooldownError(ctx *schemas.BifrostContext, provider schemas.ModelProvider) *schemas.BifrostError {
	msg := fmt.Sprintf("Provider %s is in connection cooldown", provider)
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineCircuitBreaker)
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineCircuitBreaker, schemas.LogLevelWarn, msg)
	return &schemas.BifrostError{
		IsBifrostError: true,
		StatusCode:     schemas.Ptr(503),
		Error:          &schemas.ErrorField{Type: schemas.Ptr("provider_connection_cooldown"), Message: msg},
	}
}

func connectionFailed(err *schemas.BifrostError) bool {
	if err == nil || err.Error == nil || err.Error.Type == nil {
		return false
	}
	field := err.Error
	var blocked *providerUtils.DialBlockedError
	if errors.As(field.Error, &blocked) {
		return false
	}
	switch *field.Type {
	case schemas.ProviderConnectionFailed:
		return field.Message != schemas.ErrProviderStreamTruncated
	case schemas.RequestTimedOut:
		// Only a dial timeout establishes unreachability. Slow generation does not.
		var op *net.OpError
		return errors.As(field.Error, &op) && op.Op == "dial"
	}
	return false
}

// finish counts one terminal result per request after retries. Concurrent failures
// in the same generation count towards the threshold, but once the circuit opens
// neither delayed results nor a probe invalidated by an operator can change it.
func (c *connectionCooldown) finish(admitted *connectionState, now time.Time, cfg *schemas.NetworkConfig, err *schemas.BifrostError, cancelled bool, keyName string) {
	failed := !cancelled && connectionFailed(err)
	responded := !cancelled && (err == nil || (!err.IsBifrostError && err.StatusCode != nil))
	var generation uint64
	if admitted != nil {
		generation = admitted.generation
	}
	for {
		current := c.state.Load()
		var next connectionState
		if current != nil {
			next = *current
		}
		if next.generation != generation || (next.probing && current != admitted) {
			return
		}
		switch {
		case failed:
			next.failedKey = keyName
			if next.failures < 1<<31-1 {
				next.failures++
			}
			if next.probing || next.failures >= max(1, cfg.ConnectionFailureThreshold) {
				base := cfg.ConnectionCooldownSeconds
				if base == 0 {
					base = 30
				}
				limit := cfg.ConnectionCooldownMaxSeconds
				if limit == 0 {
					limit = 300
				}
				initial := time.Duration(base) * time.Second
				next.delay = min(max(initial, 2*next.delay), time.Duration(max(base, limit))*time.Second)
				next.until = now.Add(next.delay)
				next.generation++
			}
		case responded:
			if next.failures == 0 {
				return
			}
			// Below threshold, another in-flight request may still fail after this
			// response. Only a completed probe invalidates the whole earlier generation.
			if next.probing {
				next.generation++
			}
			next = connectionState{generation: next.generation}
		case !next.probing:
			return
		}
		next.probing = false
		if c.state.CompareAndSwap(current, &next) {
			return
		}
	}
}

// A queue spans a single provider configuration. Key and alias overrides can
// address different servers within that queue. Never index by a credential or
// a caller-supplied model, and never return the configured URL to the client.
type endpointPool struct {
	baseURL     string
	endpoints   sync.Map // opaque endpoint id -> *connectionCooldown
	hasFailures atomic.Bool
}

func endpointID(base string, key *schemas.Key, model string) string {
	target := base
	alias := key.Aliases.ResolveConfig(model)
	region := ""
	switch {
	case key.AzureKeyConfig != nil:
		target = key.AzureKeyConfig.Endpoint.GetValue()
		if alias != nil && alias.AzureAliasCfg != nil && alias.Endpoint.GetValue() != "" {
			target = alias.Endpoint.GetValue()
		}
	case key.VLLMKeyConfig != nil:
		target = key.VLLMKeyConfig.URL.GetValue()
	case key.OllamaKeyConfig != nil:
		target = key.OllamaKeyConfig.URL.GetValue()
	case key.SGLKeyConfig != nil:
		target = key.SGLKeyConfig.URL.GetValue()
	case key.DatabricksKeyConfig != nil:
		target = key.DatabricksKeyConfig.WorkspaceURL.GetValue()
	case key.VertexKeyConfig != nil:
		region = key.VertexKeyConfig.Region.GetValue()
	case key.BedrockKeyConfig != nil:
		k := key.BedrockKeyConfig
		region = k.Region.GetValue()
		if k.Endpoints != nil && k.Endpoints.Runtime.GetValue() != "" {
			target = k.Endpoints.Runtime.GetValue()
		}
	case key.BedrockMantleKeyConfig != nil:
		k := key.BedrockMantleKeyConfig
		region = k.Region.GetValue()
		if k.Endpoints != nil && k.Endpoints.Mantle.GetValue() != "" {
			target = k.Endpoints.Mantle.GetValue()
		}
	case key.SageMakerKeyConfig != nil:
		k := key.SageMakerKeyConfig
		region = k.Region.GetValue()
		if k.Endpoints != nil && k.Endpoints.Runtime.GetValue() != "" {
			target = k.Endpoints.Runtime.GetValue()
		}
	case alias != nil && alias.BasetenAliasCfg != nil && alias.DeploymentURL.GetValue() != "":
		target = alias.DeploymentURL.GetValue()
	}
	if target == "" {
		target = base
	}
	if target == "" {
		if alias != nil && alias.Region.GetValue() != "" {
			region = alias.Region.GetValue()
		}
		if region == "" {
			return "default"
		}
		target = "region:" + region
	} else if u, err := url.Parse(target); err == nil && u.Host != "" {
		// Paths, query strings and HTTP credentials do not affect dialing.
		host := strings.ToLower(u.Host)
		if u.Scheme == "https" {
			host = strings.TrimSuffix(host, ":443")
		}
		if u.Scheme == "http" {
			host = strings.TrimSuffix(host, ":80")
		}
		target = u.Scheme + "://" + host
	}
	sum := sha256.Sum256([]byte(target))
	return hex.EncodeToString(sum[:12])
}

func (p *endpointPool) blocked(key *schemas.Key, model string) bool {
	if !p.hasFailures.Load() {
		return false
	}
	v, ok := p.endpoints.Load(endpointID(p.baseURL, key, model))
	return ok && v.(*connectionCooldown).blocked()
}

// connectionBlocked filters only when every eligible endpoint is unavailable.
// A lookup failure leaves normal key selection responsible for its own errors.
func (b *Bifrost) connectionBlocked(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string, ids schemas.WhiteList) bool {
	v, ok := b.requestQueues.Load(provider)
	if !ok {
		return false
	}
	p := &v.(*ProviderQueue).connections
	if !p.hasFailures.Load() {
		return false
	}
	if direct, ok := ctx.Value(schemas.BifrostContextKeyDirectKey).(schemas.Key); ok {
		return p.blocked(&direct, model)
	}
	keys, err := b.account.GetKeysForProvider(ctx, provider)
	if err != nil {
		return false
	}
	if len(keys) == 0 {
		return p.blocked(&schemas.Key{}, model)
	}
	base := b.baseProviderType(provider)
	pin, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
	name, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyName).(string)
	found := false
	for i := range keys {
		k := &keys[i]
		if (k.Enabled != nil && !*k.Enabled) || (len(ids) > 0 && !ids.IsAllowed(k.ID)) {
			continue
		}
		if (pin != "" && pin != k.ID) || (pin == "" && name != "" && name != k.Name) {
			continue
		}
		if model != "" && !keySupportsModel(base, k, model) {
			continue
		}
		found = true
		if !p.blocked(k, model) {
			return false
		}
	}
	return found
}

// connectionAttempt holds one probe across retries. A credential rotation to
// another endpoint follows an upstream response and releases the previous probe.
type connectionAttempt struct {
	pool      *endpointPool
	config    *schemas.NetworkConfig
	model     string
	keyName   string
	singleKey *schemas.Key
	id        string
	circuit   *connectionCooldown
	admitted  *connectionState
}

func (a *connectionAttempt) start(key *schemas.Key) bool {
	if a.pool == nil {
		return true
	}
	if a.singleKey != nil {
		key = a.singleKey
	}
	id := endpointID(a.pool.baseURL, key, a.model)
	if a.id == id {
		a.keyName = key.Name
		return true
	}
	if a.circuit != nil {
		a.finish(nil, false)
	}
	value, ok := a.pool.endpoints.Load(id)
	if !ok {
		value, _ = a.pool.endpoints.LoadOrStore(id, &connectionCooldown{})
	}
	c := value.(*connectionCooldown)
	state, ok := c.admit(time.Now())
	if !ok {
		return false
	}
	a.id, a.circuit, a.admitted = id, c, state
	a.keyName = key.Name
	return true
}

func (a *connectionAttempt) finish(err *schemas.BifrostError, cancelled bool) {
	if a.circuit == nil {
		return
	}
	a.circuit.finish(a.admitted, time.Now(), a.config, err, cancelled, a.keyName)
	if a.circuit.state.Load() != nil {
		a.pool.hasFailures.Store(true)
	}
	a.circuit = nil
	a.id = ""
}

// EndpointHealth describes connection outcomes on this gateway only.
type EndpointHealth struct {
	Endpoint         string `json:"endpoint"`
	FailedKey        string `json:"failed_key_name,omitempty"`
	State            string `json:"state"`
	Failures         int32  `json:"failures"`
	RemainingSeconds int64  `json:"remaining_seconds"`
	DelaySeconds     int64  `json:"delay_seconds"`
}

// ConnectionHealth returns the endpoints observed since this provider was loaded.
func (b *Bifrost) ConnectionHealth(provider schemas.ModelProvider) ([]EndpointHealth, bool) {
	v, ok := b.requestQueues.Load(provider)
	if !ok {
		return nil, false
	}
	rows := []EndpointHealth{}
	now := time.Now()
	v.(*ProviderQueue).connections.endpoints.Range(func(key, value any) bool {
		row := EndpointHealth{Endpoint: key.(string), State: "available"}
		if s := value.(*connectionCooldown).state.Load(); s != nil {
			row.Failures = s.failures
			row.FailedKey = s.failedKey
			row.DelaySeconds = int64(s.delay / time.Second)
			switch {
			case s.probing:
				row.State = "probing"
			case now.Before(s.until):
				row.State = "cooldown"
				row.RemainingSeconds = int64((s.until.Sub(now) + time.Second - 1) / time.Second)
			case !s.until.IsZero():
				row.State = "ready"
			case s.failures > 0:
				row.State = "degraded"
			}
		}
		rows = append(rows, row)
		return true
	})
	slices.SortFunc(rows, func(a, b EndpointHealth) int { return strings.Compare(a.Endpoint, b.Endpoint) })
	return rows, true
}

// ResetConnectionCooldown invalidates outstanding results for one endpoint.
func (b *Bifrost) ResetConnectionCooldown(provider schemas.ModelProvider, id string) bool {
	v, ok := b.requestQueues.Load(provider)
	if !ok {
		return false
	}
	entry, ok := v.(*ProviderQueue).connections.endpoints.Load(id)
	if !ok {
		return false
	}
	c := entry.(*connectionCooldown)
	for {
		old := c.state.Load()
		generation := uint64(1)
		if old != nil {
			generation = old.generation + 1
		}
		if c.state.CompareAndSwap(old, &connectionState{generation: generation}) {
			return true
		}
	}
}
