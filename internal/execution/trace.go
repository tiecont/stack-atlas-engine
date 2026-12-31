package execution

import (
	"context"
	"time"
)

// TraceContext carries request correlation, W3C trace context, and enqueue
// timestamp across worker processing boundaries without coupling the domain
// layer to Kafka wire schemas.
type TraceContext struct {
	EventID       string
	CorrelationID string
	Traceparent   string
	EnqueuedAt    time.Time
}

type traceContextKey struct{}

// WithTraceContext attaches TraceContext metadata to ctx.
func WithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, traceContextKey{}, tc)
}

// TraceContextFrom extracts TraceContext metadata from ctx if present.
func TraceContextFrom(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	tc, ok := ctx.Value(traceContextKey{}).(TraceContext)
	return tc, ok
}
