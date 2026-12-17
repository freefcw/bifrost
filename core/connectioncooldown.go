package bifrost

import (
	"errors"
	"fmt"
	"net"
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
	until   time.Time
	probing bool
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
	probe := &connectionState{until: s.until, probing: true}
	return probe, c.state.CompareAndSwap(s, probe)
}

func cooldownError(ctx *schemas.BifrostContext, provider schemas.ModelProvider) *schemas.BifrostError {
	msg := fmt.Sprintf("Provider %s is in connection cooldown", provider)
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineCircuitBreaker)
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineCircuitBreaker, schemas.LogLevelWarn, msg)
	return &schemas.BifrostError{
		StatusCode: schemas.Ptr(503),
		Error:      &schemas.ErrorField{Type: schemas.Ptr("provider_connection_cooldown"), Message: msg},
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

func (c *connectionCooldown) finish(s *connectionState, now time.Time, seconds int32, err *schemas.BifrostError, cancelled bool) {
	switch {
	case !cancelled && connectionFailed(err):
		if seconds == 0 {
			seconds = 30
		}
		c.state.CompareAndSwap(s, &connectionState{until: now.Add(time.Duration(seconds) * time.Second)})
	case s == nil || !s.probing:
		return
	case !cancelled && (err == nil || (!err.IsBifrostError && err.StatusCode != nil)):
		// An upstream HTTP response establishes connectivity even on a 4xx/5xx.
		c.state.CompareAndSwap(s, &connectionState{})
	default:
		// A cancelled or locally rejected probe leaves the next caller free to probe.
		c.state.CompareAndSwap(s, &connectionState{until: s.until})
	}
}
