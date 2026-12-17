package ea

// Options configures an EA instance.
import "time"

type Options struct {
	ServerName   string        // base host:port (e.g., market:4000 without scheme)
	ReqTimeout   time.Duration // timeout for processing queued grow/shrink items
	AppName      string        // docker container name (app name)
	TickInterval time.Duration // how often to kick the main loop
	StatePath    string        // path for persistent state (default ./ea_state.json)
	AppRegistry  Registry      // app-supplied function set
	RunID        string
	DashboardURL string
	// StepDriven: the tenant's simulator drives the main loop, one /step call
	// per simulator tick, instead of a free-running wall-clock ticker (see
	// runStepped). A full pass runs every StepPeriod steps and in any step in
	// which grow/shrink requests are queued.
	StepDriven bool
	StepPeriod int // 0: TickInterval / LFC_SIM_TICK_MS (1 s / 100 ms = 10)
}

// Registry holds app-specific callbacks.
// CalcPrice has access to NodeSpec and OrderBook and returns a BUY limit price.
type Registry struct {
	CalcPrice    func(node NodeSpec, book OrderBook, growShrink string) float64
	ExplainPrice func(node NodeSpec, book OrderBook, growShrink string, price float64) PriceDecision
	// PostedInputs, if set, is what the tenant tells the EA when the market posts
	// a price (FCFS, FCFS-P): whether node n is useful to it, whether it is
	// protected (SHRINK), its remaining budget, and how many ticks it plans to
	// hold n. The EA then decides by the posted-price rule (posted.go) instead
	// of asking CalcPrice. Nil: CalcPrice is used in every market.
	PostedInputs func(node NodeSpec, growShrink string) PostedInputs
}

type PriceDecision struct {
	PolicyID string `json:"policy_id,omitempty"`
	PolicyVersion string `json:"policy_version,omitempty"`
	Action string `json:"action"`
	Node NodeSpec `json:"node"`
	MarketInputs OrderBook `json:"market_inputs"`
	Inputs map[string]any `json:"inputs,omitempty"`
	Components map[string]float64 `json:"components,omitempty"`
	Price float64 `json:"price"`
	Rationale []string `json:"rationale,omitempty"`
}

// NodeSpec describes a desired node to grow/shrink.
type NodeSpec struct {
	NodeType string         `json:"NodeType"`
	Locality string         `json:"locality"`
	RelTo    string         `json:"relTo"`
	Meta     map[string]any `json:"meta"`
}

// OrderBook mirrors the market response for an instrument.
type OrderBook struct {
	BestBid float64 `json:"BestBidPrice"`
	BestAsk float64 `json:"BestAskPrice"`
	// Rent is what holding this node costs per tick: the posted price when the
	// market reports one (FCFS, FCFS-P), else the best bid by others (the
	// LaissezCloud rent). Billing and the sell test use it.
	Rent float64 `json:"RentPrice"`
	// Posted is the price the market will bill this caller for the node when
	// it posts one (FCFS, FCFS-P); 0 in LaissezCloud, which has no posted price.
	Posted float64 `json:"PostedPrice,omitempty"`
}

type HeldNode struct {
	ob           OrderBook
	shrkInProg   bool
	protectUntil time.Time
	protectStep  int64 // StepDriven: protected while the step count is below this
}

// persistent on-disk state for app/trading account ids.
type persisted struct {
	TradingAccID string `json:string`
}

// LocalityInfo alone
type LocalityInfo struct {
	Locality    string `json:"locality"`
	RelativeTo  string `json:"relTo"`
	CallerAppId string `json:"callerAppId,omitempty"`
}

type OrderInfo struct {
	Side       string  `json:"side"`
	Type       string  `json:"type"`
	Price      float64 `json:"price"`
	Ticks      int64   `json:"ticks"` // stored price level, thousandths (see marketPrice)
	Locality   string  `json:"locality"`
	RelativeTo string  `json:"relTo"`
	Instrument string  `json:"instrument"`
}
