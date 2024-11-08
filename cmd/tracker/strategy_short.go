package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// strategyJournal — отдельный JSONL для псевдо-стратегии (не реальные ордера).
type strategyJournal struct {
	mu       sync.Mutex
	f        *os.File
	w        *bufio.Writer
	wsURL    string
	notional float64
	maxWatch time.Duration
	movePct  float64 // ±% от цены входа (шорт: вниз = плюс, вверх = минус)
}

func newStrategyJournal(path, wsURL string, notional float64, maxWatch time.Duration, movePct float64) (*strategyJournal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &strategyJournal{
		f:        f,
		w:        bufio.NewWriter(f),
		wsURL:    wsURL,
		notional: notional,
		maxWatch: maxWatch,
		movePct:  movePct,
	}, nil
}

func (j *strategyJournal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	_ = j.w.Flush()
	return j.f.Close()
}

func (j *strategyJournal) writeJSON(v any) {
	j.mu.Lock()
	defer j.mu.Unlock()
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	_, _ = j.w.Write(append(b, '\n'))
	_ = j.w.Flush()
}

const stratRuleShort = "pseudo-short-move-pct"

type stratRunStart struct {
	Event    string      `json:"event"`
	RunID    string      `json:"run_id"`
	Alert    alertRecord `json:"alert"`
	Note     string      `json:"note"`
	Rule     string      `json:"rule"`
	WS       string      `json:"ws"`
	MaxWait  string      `json:"max_wait"`
	MovePct  float64     `json:"move_pct"`
}

type stratShortOpened struct {
	Event           string  `json:"event"`
	RunID           string  `json:"run_id"`
	Symbol          string  `json:"symbol"`
	EntryPrice      float64 `json:"entry_price"`
	TakeProfitPrice float64 `json:"take_profit_price"` // шорт: цена −move_pct%
	StopLossPrice   float64 `json:"stop_loss_price"`   // шорт: цена +move_pct%
	MovePct         float64 `json:"move_pct"`
}

type stratRunEnd struct {
	Event              string  `json:"event"`
	RunID              string  `json:"run_id"`
	Symbol             string  `json:"symbol"`
	Outcome            string  `json:"outcome"`
	PnlHypotheticalUSD float64 `json:"pnl_hypothetical_usd"`
	EntryPrice         float64 `json:"entry_price"`
	LastPrice          float64 `json:"last_price"`
	TakeProfitPrice    float64 `json:"take_profit_price"`
	StopLossPrice      float64 `json:"stop_loss_price"`
	MovePct            float64 `json:"move_pct"`
	Rule               string  `json:"rule"`
	WatchDuration      string  `json:"watch_duration"`
	Err                string  `json:"error,omitempty"`
}

type tickerEnvelope struct {
	Topic string          `json:"topic"`
	Data  json.RawMessage `json:"data"`
}

// startShortOnAlertStrategy: после алерта по ликвидации лонга — псевдо-шорт по первому lastPrice из tickers.
// Выход: цена упала на move_pct% от входа → +notional; поднялась на move_pct% → −notional; иначе timeout → 0.
func startShortOnAlertStrategy(parent context.Context, j *strategyJournal, a alertRecord) {
	if j == nil || a.ForcedExecution != "sell" {
		return
	}

	runID := fmt.Sprintf("%d_%s", time.Now().UnixNano(), a.Symbol)
	move := j.movePct
	if move <= 0 {
		move = 1
	}
	fDown := 1 - move/100
	fUp := 1 + move/100

	j.writeJSON(stratRunStart{
		Event:   "run_start",
		RunID:   runID,
		Alert:   a,
		Note:    "pseudo short: entry = first tickers.lastPrice; TP if last <= entry*(1-move_pct/100); SL if last >= entry*(1+move_pct/100)",
		Rule:    stratRuleShort,
		WS:      j.wsURL,
		MaxWait: j.maxWatch.String(),
		MovePct: move,
	})
	log.Printf("strategy run_start run_id=%s symbol=%s (short sim, move=%.2f%%)", runID, a.Symbol, move)

	ctx, cancel := context.WithTimeout(parent, j.maxWatch)
	defer cancel()

	start := time.Now()

	u, err := url.Parse(j.wsURL)
	if err != nil {
		j.writeJSON(stratRunEnd{Event: "run_end", RunID: runID, Symbol: a.Symbol, Outcome: "ws_url_error",
			Rule: stratRuleShort, WatchDuration: time.Since(start).String(), Err: err.Error(), MovePct: move})
		return
	}

	d := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	conn, _, err := d.DialContext(ctx, u.String(), nil)
	if err != nil {
		j.writeJSON(stratRunEnd{Event: "run_end", RunID: runID, Symbol: a.Symbol, Outcome: "dial_error",
			Rule: stratRuleShort, WatchDuration: time.Since(start).String(), Err: err.Error(), MovePct: move})
		return
	}
	defer conn.Close()

	topic := "tickers." + a.Symbol
	sub := subscribeMsg{Op: "subscribe", Args: []string{topic}, ReqID: "strat-" + runID}
	_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
	if err := conn.WriteJSON(sub); err != nil {
		j.writeJSON(stratRunEnd{Event: "run_end", RunID: runID, Symbol: a.Symbol, Outcome: "subscribe_error",
			Rule: stratRuleShort, WatchDuration: time.Since(start).String(), Err: err.Error(), MovePct: move})
		return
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
				_ = conn.WriteJSON(map[string]string{"op": "ping"})
			}
		}
	}()

	var entry, tp, sl float64
	opened := false
	lastP := 0.0
	const readTick = 8 * time.Second

	finish := func(outcome string, pnl float64, errStr string) {
		e := stratRunEnd{
			Event: "run_end", RunID: runID, Symbol: a.Symbol, Outcome: outcome,
			PnlHypotheticalUSD: pnl, EntryPrice: entry, LastPrice: lastP,
			TakeProfitPrice: tp, StopLossPrice: sl, MovePct: move,
			Rule: stratRuleShort, WatchDuration: time.Since(start).String(), Err: errStr,
		}
		j.writeJSON(e)
		log.Printf("strategy %s %s outcome=%s pnl_hypo=$%.2f entry=%.8g last=%.8g", runID, a.Symbol, outcome, pnl, entry, lastP)
	}

	for {
		select {
		case <-ctx.Done():
			if !opened {
				finish("no_entry_timeout", 0, "")
				return
			}
			finish("timeout_no_tp_sl", 0, "")
			return
		default:
		}

		_ = conn.SetReadDeadline(time.Now().Add(readTick))
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if ctx.Err() != nil {
					if !opened {
						finish("no_entry_timeout", 0, "")
					} else {
						finish("timeout_no_tp_sl", 0, "")
					}
					return
				}
				continue
			}
			if opened {
				finish("read_error", 0, err.Error())
			} else {
				j.writeJSON(stratRunEnd{Event: "run_end", RunID: runID, Symbol: a.Symbol, Outcome: "read_error_before_entry",
					Rule: stratRuleShort, WatchDuration: time.Since(start).String(), Err: err.Error(), MovePct: move})
			}
			return
		}

		var env tickerEnvelope
		if json.Unmarshal(data, &env) != nil {
			continue
		}
		if env.Topic != topic {
			continue
		}
		lp, ok := parseTickerLastPrice(env.Data)
		if !ok || lp <= 0 {
			continue
		}
		lastP = lp

		if !opened {
			entry = lp
			tp = entry * fDown
			sl = entry * fUp
			opened = true
			j.writeJSON(stratShortOpened{
				Event:           "short_opened",
				RunID:           runID,
				Symbol:          a.Symbol,
				EntryPrice:      entry,
				TakeProfitPrice: tp,
				StopLossPrice:   sl,
				MovePct:         move,
			})
			log.Printf("strategy short_opened run_id=%s %s entry=%.8g tp=%.8g sl=%.8g", runID, a.Symbol, entry, tp, sl)
		}

		if lastP <= tp {
			finish("price_down_take_profit", j.notional, "")
			return
		}
		if lastP >= sl {
			finish("price_up_stop_loss", -j.notional, "")
			return
		}
	}
}

func parseTickerLastPrice(data json.RawMessage) (float64, bool) {
	if len(data) == 0 || string(data) == "null" {
		return 0, false
	}
	s := strings.TrimSpace(string(data))
	if s == "" {
		return 0, false
	}
	if s[0] == '[' {
		var arr []struct {
			LastPrice string `json:"lastPrice"`
		}
		if json.Unmarshal(data, &arr) != nil || len(arr) == 0 {
			return 0, false
		}
		return parseFloat(arr[0].LastPrice)
	}
	var one struct {
		LastPrice string `json:"lastPrice"`
	}
	if json.Unmarshal(data, &one) != nil {
		return 0, false
	}
	return parseFloat(one.LastPrice)
}
