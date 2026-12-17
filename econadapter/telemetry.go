package ea

import (
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Tracer and Meter can be set by applications embedding EA.
// They are used for spans and metrics if non-nil.
var Tracer trace.Tracer
var Meter metric.Meter
