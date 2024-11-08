// Command tracker connects to Bybit public linear WebSocket, sums liquidation notional
// over a rolling window (see -mode), and appends JSON lines when the sum crosses -threshold.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

const (
	defaultWS     = "wss://stream.bybit.com/v5/public/linear"
	testnetWS     = "wss://stream-testnet.bybit.com/v5/public/linear"
	pingInterval  = 20 * time.Second
	readDeadline  = 90 * time.Second
	writeWait     = 10 * time.Second
	reconnectMin  = time.Second
	reconnectMax  = 30 * time.Second
)

// Default symbols: liquid USDT linear perpetuals on Bybit (15 pairs).
var defaultSymbols = []string{
	"BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "BNBUSDT",
	"ADAUSDT", "AVAXUSDT", "DOTUSDT", "LINKUSDT", "LTCUSDT", "ARBUSDT",
	"OPUSDT", "ATOMUSDT", "APTUSDT",
}

type subscribeMsg struct {
	Op     string   `json:"op"`
	Args   []string `json:"args"`
	ReqID  string   `json:"req_id,omitempty"`
}

type wsEnvelope struct {
	Success bool            `json:"success"`
	RetMsg  string          `json:"ret_msg"`
	Op      string          `json:"op"`
	Topic   string          `json:"topic"`
	Type    string          `json:"type"`
	TS      int64           `json:"ts"`
	Data    json.RawMessage `json:"data"`
}

type liqRow struct {
	T int64  `json:"T"`
	S string `json:"s"`
	Side string `json:"S"`
	V string `json:"v"`
	P string `json:"p"`
}

type windowEvent struct {
	ts       int64
	notional float64
}

type symbolState struct {
	mu          sync.Mutex
	events      []windowEvent
	armed       bool // false after trigger until sum drops below rearm level
	lastTrigger time.Time
}

// metrics counts liquidation rows since process start (survives WS reconnect).
type metrics struct {
	LiqMessages atomic.Uint64 // WS messages with allLiquidation.* topic
	LongRows    atomic.Uint64
	ShortRows   atomic.Uint64
}

type sideFilter struct {
	buy  bool
	sell bool
}

type alertRecord struct {
	TimeUTC            string  `json:"time_utc"`
	Symbol             string  `json:"symbol"`
	Window             string  `json:"window"`
	ThresholdUSD       float64 `json:"threshold_usd"`
	SumUSD             float64 `json:"sum_usd"`
	EventsInWindow     int     `json:"events_in_window"`
	Mode               string  `json:"mode"`
	LiquidationSide    string  `json:"liquidation_side"`    // long | short (чью маржу сняли)
	ForcedExecution    string  `json:"forced_execution"`   // sell | buy (принудительная агрессия на рынке)
	BankruptcyPrice    float64 `json:"bankruptcy_price"`     // поле p из WS на этом тике (цена банкротства, не mark)
	LiquidationEventMs int64   `json:"liquidation_event_ms"` // T из WS (мс)
}

func parseMode(s string) (sideFilter, string, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "long":
		return sideFilter{buy: true, sell: false}, "long", nil
	case "short":
		return sideFilter{buy: false, sell: true}, "short", nil
	case "both":
		return sideFilter{buy: true, sell: true}, "both", nil
	default:
		return sideFilter{}, "", fmt.Errorf("-mode must be long, short, or both, got %q", s)
	}
}

func parseSymbols(s string) []string {
	if strings.TrimSpace(s) == "" {
		out := make([]string, len(defaultSymbols))
		copy(out, defaultSymbols)
		return out
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(strings.ToUpper(p))
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseFloat(s string) (float64, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func topicSymbol(topic string) (string, bool) {
	const pfx = "allLiquidation."
	if !strings.HasPrefix(topic, pfx) {
		return "", false
	}
	return strings.TrimPrefix(topic, pfx), true
}

// liquidationExecution maps WS position side: Buy = long liquidated → forced sell; Sell = short → forced buy.
func liquidationExecution(wsSide string) (liqSide, forced string) {
	switch wsSide {
	case "Buy":
		return "long", "sell"
	case "Sell":
		return "short", "buy"
	default:
		return "", ""
	}
}

func (st *symbolState) addAndSum(nowMs int64, windowMs int64, notional float64) float64 {
	st.mu.Lock()
	defer st.mu.Unlock()
	cutoff := nowMs - windowMs
	ev := windowEvent{ts: nowMs, notional: notional}
	// append then prune
	st.events = append(st.events, ev)
	i := 0
	for i < len(st.events) && st.events[i].ts < cutoff {
		i++
	}
	if i > 0 {
		st.events = st.events[i:]
	}
	sum := 0.0
	for _, e := range st.events {
		sum += e.notional
	}
	return sum
}

func (st *symbolState) eventsLen() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return len(st.events)
}

func (st *symbolState) shouldTrigger(sum, threshold, rearmFrac float64) (fire bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.armed {
		if sum < threshold*rearmFrac {
			st.armed = true
		}
		return false
	}
	if sum >= threshold {
		st.armed = false
		st.lastTrigger = time.Now().UTC()
		return true
	}
	return false
}

func main() {
	var (
		symbolsFlag   = flag.String("symbols", "", "Comma-separated linear symbols (default: built-in 15 majors)")
		windowDur     = flag.Duration("window", time.Minute, "Rolling window for summing liquidation notional (USD)")
		thresholdUSD  = flag.Float64("threshold", 500_000, "Minimum sum of notional (USD) in window to log (see -mode)")
		rearmFrac     = flag.Float64("rearm-frac", 0.5, "Fraction of threshold sum must fall below before next alert")
		modeFlag      = flag.String("mode", "long", "Liquidation sides counted toward threshold: long (Buy), short (Sell), both")
		statsInterval = flag.Duration("stats", 0, "Log liquidation row counts to stderr on this interval (e.g. 1m; 0=off)")
		outPath       = flag.String("out", "long_liquidation_alerts.jsonl", "Append-only JSON lines log file")
		strategyOut     = flag.String("strategy-out", "", "JSONL journal for pseudo short-after-alert sim (empty=off)")
		strategyNotional = flag.Float64("strategy-notional", 100, "Hypothetical +/- USD on TP/SL (not real fills)")
		strategyMax     = flag.Duration("strategy-max", 30*time.Minute, "Max watch time per strategy goroutine")
		strategyMovePct = flag.Float64("strategy-move-pct", 1, "Short sim: TP if price drops this %% from entry; SL if rises this %%")
		testnet       = flag.Bool("testnet", false, "Use Bybit testnet WebSocket")
		verbose       = flag.Bool("v", false, "Log subscription and raw errors to stderr")
	)
	flag.Parse()

	// Literal "..." before any -flag makes flag.Parse stop early; flags after "..." are ignored.
	dotIdx := -1
	for i := 1; i < len(os.Args); i++ {
		if os.Args[i] == "..." {
			dotIdx = i
			break
		}
	}
	if dotIdx >= 0 {
		for i := dotIdx + 1; i < len(os.Args); i++ {
			if strings.HasPrefix(os.Args[i], "-") {
				log.Fatal(`literal "..." appears before some -flags: the Go flag package stops at the first non-flag argument, so options after "..." were not applied.

Example (all flags, no ellipsis):
  go run ./cmd/tracker -strategy-out strategy_runs.jsonl -strategy-notional 100 -strategy-move-pct 1 -strategy-max 30m -threshold 200000 -out alerts.jsonl`)
			}
		}
	}
	if len(flag.Args()) > 0 {
		log.Printf("warning: unparsed trailing arguments: %q", flag.Args())
	}

	if *rearmFrac <= 0 || *rearmFrac >= 1 {
		log.Fatal("-rearm-frac must be between 0 and 1 (exclusive), e.g. 0.5")
	}

	sides, modeName, err := parseMode(*modeFlag)
	if err != nil {
		log.Fatal(err)
	}

	symbols := parseSymbols(*symbolsFlag)
	if len(symbols) == 0 {
		log.Fatal("no symbols after parsing -symbols")
	}

	states := make(map[string]*symbolState)
	for _, sym := range symbols {
		states[sym] = &symbolState{armed: true}
	}

	metrics := &metrics{}

	out, err := os.OpenFile(*outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Fatalf("open out file: %v", err)
	}
	defer out.Close()
	w := bufio.NewWriter(out)
	defer w.Flush()

	wsURL := defaultWS
	if *testnet {
		wsURL = testnetWS
	}

	var strat *strategyJournal
	if strings.TrimSpace(*strategyOut) != "" {
		sj, err := newStrategyJournal(*strategyOut, wsURL, *strategyNotional, *strategyMax, *strategyMovePct)
		if err != nil {
			log.Fatalf("strategy journal: %v", err)
		}
		strat = sj
		defer func() {
			if err := strat.Close(); err != nil {
				log.Printf("strategy journal close: %v", err)
			}
		}()
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if *statsInterval > 0 {
		go func() {
			t := time.NewTicker(*statsInterval)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					log.Printf("stats mode=%s liq_ws_msgs=%d long_rows=%d short_rows=%d (only -mode sides count toward threshold)",
						modeName, metrics.LiqMessages.Load(), metrics.LongRows.Load(), metrics.ShortRows.Load())
				}
			}
		}()
	}

	args := make([]string, 0, len(symbols))
	for _, s := range symbols {
		args = append(args, "allLiquidation."+s)
	}

	log.Printf("tracker: %d symbols mode=%s window=%s threshold=$%.0f out=%s ws=%s",
		len(symbols), modeName, *windowDur, *thresholdUSD, *outPath, wsURL)
	if strat != nil {
		log.Printf("strategy journal enabled: %s notional=$%.0f max=%s move_pct=%.2f%% (pseudo short on alert, spawn on forced_execution=sell)",
			*strategyOut, *strategyNotional, strategyMax.String(), *strategyMovePct)
	} else {
		log.Printf("strategy journal: disabled — pass -strategy-out path.jsonl (if -strategy-out was on the command line but ignored, a literal \"...\" before flags breaks Go's flag parser)")
	}
	if *statsInterval <= 0 {
		log.Printf("hint: if alerts stay empty, try -stats 1m (see activity) or -mode both (default mode=long counts only Buy / long liqs)")
	}

	go runReader(ctx, wsURL, args, *windowDur, *thresholdUSD, *rearmFrac, states, w, *verbose, metrics, sides, modeName, strat)

	<-ctx.Done()
	log.Println("shutting down")
}

func runReader(
	ctx context.Context,
	wsURL string,
	args []string,
	window time.Duration,
	threshold float64,
	rearmFrac float64,
	states map[string]*symbolState,
	out *bufio.Writer,
	verbose bool,
	metrics *metrics,
	sides sideFilter,
	modeName string,
	strat *strategyJournal,
) {
	backoff := reconnectMin
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		err := oneConnection(ctx, wsURL, args, window, threshold, rearmFrac, states, out, verbose, metrics, sides, modeName, strat)
		if ctx.Err() != nil {
			return
		}
		log.Printf("websocket ended: %v; reconnect in %s", err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if time.Since(start) > 60*time.Second {
			backoff = reconnectMin
		} else if backoff < reconnectMax {
			backoff *= 2
			if backoff > reconnectMax {
				backoff = reconnectMax
			}
		}
	}
}

func oneConnection(
	ctx context.Context,
	wsURL string,
	args []string,
	window time.Duration,
	threshold float64,
	rearmFrac float64,
	states map[string]*symbolState,
	out *bufio.Writer,
	verbose bool,
	metrics *metrics,
	sides sideFilter,
	modeName string,
	strat *strategyJournal,
) error {
	u, err := url.Parse(wsURL)
	if err != nil {
		return err
	}
	d := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	conn, _, err := d.DialContext(ctx, u.String(), nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	sub := subscribeMsg{Op: "subscribe", Args: args, ReqID: "liq-tracker-1"}
	if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}
	if err := conn.WriteJSON(sub); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	if verbose {
		log.Printf("subscribed to %d topics", len(args))
	}

	pingCtx, pingCancel := context.WithCancel(ctx)
	defer pingCancel()
	go func() {
		t := time.NewTicker(pingInterval)
		defer t.Stop()
		for {
			select {
			case <-pingCtx.Done():
				return
			case <-t.C:
				_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
				if err := conn.WriteJSON(map[string]string{"op": "ping"}); err != nil {
					return
				}
			}
		}
	}()

	for {
		if err := conn.SetReadDeadline(time.Now().Add(readDeadline)); err != nil {
			return err
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		var env wsEnvelope
		if err := json.Unmarshal(data, &env); err != nil {
			if verbose {
				log.Printf("skip non-json: %s", string(data))
			}
			continue
		}
		if env.Op == "ping" || env.Op == "pong" || env.Op == "auth" {
			continue
		}
		if env.Op == "subscribe" {
			if verbose {
				log.Printf("subscribe ack success=%v ret=%s", env.Success, env.RetMsg)
			}
			continue
		}
		sym, ok := topicSymbol(env.Topic)
		if !ok {
			continue
		}
		st := states[sym]
		if st == nil {
			continue
		}

		rows, err := parseLiquidationData(env.Data)
		if err != nil {
			if verbose {
				log.Printf("%s parse data: %v", sym, err)
			}
			continue
		}
		if len(rows) == 0 {
			continue
		}
		metrics.LiqMessages.Add(1)

		windowMs := window.Milliseconds()
		for _, row := range rows {
			switch row.Side {
			case "Buy":
				metrics.LongRows.Add(1)
			case "Sell":
				metrics.ShortRows.Add(1)
			default:
				continue
			}
			if row.Side == "Buy" && !sides.buy {
				continue
			}
			if row.Side == "Sell" && !sides.sell {
				continue
			}
			vol, ok1 := parseFloat(row.V)
			price, ok2 := parseFloat(row.P)
			if !ok1 || !ok2 || vol <= 0 || price <= 0 {
				continue
			}
			notional := vol * price
			ts := row.T
			if ts <= 0 {
				ts = env.TS
			}
			sum := st.addAndSum(ts, windowMs, notional)
			if st.shouldTrigger(sum, threshold, rearmFrac) {
				liqSide, forced := liquidationExecution(row.Side)
				rec := alertRecord{
					TimeUTC:            time.Now().UTC().Format(time.RFC3339Nano),
					Symbol:             sym,
					Window:             window.String(),
					ThresholdUSD:       threshold,
					SumUSD:             sum,
					EventsInWindow:     st.eventsLen(),
					Mode:               modeName,
					LiquidationSide:    liqSide,
					ForcedExecution:    forced,
					BankruptcyPrice:    price,
					LiquidationEventMs: ts,
				}
				line, _ := json.Marshal(rec)
				if _, err := out.Write(append(line, '\n')); err != nil {
					log.Printf("write alert: %v", err)
				}
				if err := out.Flush(); err != nil {
					log.Printf("flush: %v", err)
				}
				log.Printf("ALERT %s mode=%s liq=%s forced=%s bankruptcy_price=%.8g sum=$%.0f / threshold $%.0f (events=%d)",
					sym, modeName, liqSide, forced, price, sum, threshold, rec.EventsInWindow)
				if strat != nil && rec.ForcedExecution == "sell" {
					ar := rec
					go startShortOnAlertStrategy(ctx, strat, ar)
				}
			}
		}
	}
}

func parseLiquidationData(raw json.RawMessage) ([]liqRow, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	// array form
	if raw[0] == '[' {
		var rows []liqRow
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, err
		}
		return rows, nil
	}
	// single object
	var one liqRow
	if err := json.Unmarshal(raw, &one); err != nil {
		return nil, err
	}
	return []liqRow{one}, nil
}
