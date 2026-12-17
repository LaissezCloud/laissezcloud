package ea

import (
    "bytes"
    "context"
    "encoding/json"
    "net/http"
    "os"
    "time"
    "go.opentelemetry.io/otel/trace"
    "github.com/google/uuid"
)

// ledger stores a generic, append-only event envelope in the dashboard.
func (e *EA) ledger(ctx context.Context, kind string, payload map[string]any) {
    if e.opts.DashboardURL == "" { return }
    sc := trace.SpanContextFromContext(ctx)
    payload["kind"] = kind; payload["event_id"] = uuid.NewString(); payload["run_id"] = e.opts.RunID
    payload["ts"] = time.Now().UTC().Format(time.RFC3339Nano); payload["application"] = e.opts.AppName; payload["source"] = "econagent"
    payload["trace_id"] = sc.TraceID().String(); payload["span_id"] = sc.SpanID().String()
    go func() {
        b, _ := json.Marshal(payload)
        req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, e.opts.DashboardURL+"/events", bytes.NewReader(b)); if err != nil { return }
        req.Header.Set("Content-Type", "application/json"); resp, err := http.DefaultClient.Do(req); if err == nil && resp != nil { resp.Body.Close() }
    }()
}

func (e *EA) decision(ctx context.Context, n NodeSpec, book OrderBook, action string, price float64) string {
    d := PriceDecision{Action: action, Node: n, MarketInputs: book, Price: price}
    if e.opts.AppRegistry.ExplainPrice != nil { d = e.opts.AppRegistry.ExplainPrice(n, book, action, price); d.Price = price; d.Action = action; d.Node = n; d.MarketInputs = book }
    if d.PolicyID == "" { d.PolicyID = os.Getenv("LC_POLICY_ID") }
    if d.PolicyVersion == "" { d.PolicyVersion = os.Getenv("LC_POLICY_VERSION") }
    id := uuid.NewString(); raw, _ := json.Marshal(d); payload := map[string]any{"decision_id": id}; _ = json.Unmarshal(raw, &payload)
    e.ledger(ctx, "price_decision", payload); return id
}

func dashboardDefaults(o *Options) {
    if o.RunID == "" { o.RunID = os.Getenv("LC_RUN_ID") }
    if o.DashboardURL == "" { o.DashboardURL = os.Getenv("LC_DASHBOARD_URL") }
}
