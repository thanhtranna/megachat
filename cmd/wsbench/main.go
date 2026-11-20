// wsbench — WebSocket benchmark tool for MegaChat gateway
//
// Usage:
//
//	go run ./cmd/wsbench [flags]
//	go run ./cmd/wsbench -mode=latency
//	go run ./cmd/wsbench -mode=throughput -conns=500 -duration=60s
//	go run ./cmd/wsbench -mode=connect -conns=300
//	go run ./cmd/wsbench -addr=staging:8080 -conns=200 -msg-rate=5 -duration=2m
package main

import (
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	"github.com/oklog/ulid/v2"
)

const toolVersion = "1.0.0"

// ── Protocol types (matching gateway/handler/ws_handler.go) ─────────────────

type jwtClaims struct {
	UserID   string `json:"uid"`
	Username string `json:"usr"`
	jwt.RegisteredClaims
}

type wsClientMsg struct {
	Type    string      `json:"type"`
	Payload interface{} `json:"payload"`
}

type wsServerMsg struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// ── Config ───────────────────────────────────────────────────────────────────

type benchConfig struct {
	addr     string
	conns    int
	duration time.Duration
	rampUp   time.Duration
	roomIDs  []string
	rooms    int
	msgRate  float64 // msgs/sec per conn; 0 = connection-only (no messages)
	secret   string
	report   time.Duration
	churn    bool // if true: repeatedly connect/disconnect instead of holding
	tls      bool
}

// ── Metrics ──────────────────────────────────────────────────────────────────

type benchMetrics struct {
	// Atomic counters
	connAttempts int64
	connErrors   int64
	msgSent      int64
	msgAcked     int64
	msgFailed    int64
	activeConns  int64

	// Protected latency samples
	mu           sync.Mutex
	connTimesMs  []float64
	msgLatencyMs []float64
}

func (m *benchMetrics) recordConnTime(d time.Duration) {
	m.mu.Lock()
	m.connTimesMs = append(m.connTimesMs, msf(d))
	m.mu.Unlock()
}

func (m *benchMetrics) recordMsgLatency(d time.Duration) {
	m.mu.Lock()
	m.msgLatencyMs = append(m.msgLatencyMs, msf(d))
	m.mu.Unlock()
}

func (m *benchMetrics) snapshot() (connTimes, latencies []float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ct := make([]float64, len(m.connTimesMs))
	copy(ct, m.connTimesMs)
	ml := make([]float64, len(m.msgLatencyMs))
	copy(ml, m.msgLatencyMs)
	return ct, ml
}

func msf(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000.0
}

// ── Statistics ────────────────────────────────────────────────────────────────

type perfStats struct {
	n              int
	min, mean, p50 float64
	p95, p99, max  float64
}

func calcStats(samples []float64) perfStats {
	if len(samples) == 0 {
		return perfStats{}
	}
	s := make([]float64, len(samples))
	copy(s, samples)
	sort.Float64s(s)

	var sum float64
	for _, v := range s {
		sum += v
	}

	pct := func(p float64) float64 {
		i := int(math.Ceil(float64(len(s))*p/100)) - 1
		if i < 0 {
			i = 0
		}
		if i >= len(s) {
			i = len(s) - 1
		}
		return s[i]
	}

	return perfStats{
		n:    len(s),
		min:  s[0],
		mean: sum / float64(len(s)),
		p50:  pct(50),
		p95:  pct(95),
		p99:  pct(99),
		max:  s[len(s)-1],
	}
}

// ── JWT ───────────────────────────────────────────────────────────────────────

func signToken(secret, userID, username string) (string, error) {
	now := time.Now()
	c := &jwtClaims{
		UserID:   userID,
		Username: username,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(now.Add(2 * time.Hour)),
			IssuedAt:  jwt.NewNumericDate(now),
			ID:        ulid.MustNew(ulid.Timestamp(now), rand.Reader).String(),
			Issuer:    "megachat",
			Subject:   "access",
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(secret))
}

// ── Dialer ────────────────────────────────────────────────────────────────────

func dialGateway(cfg *benchConfig, id int) (*websocket.Conn, time.Duration, error) {
	token, err := signToken(cfg.secret,
		fmt.Sprintf("bench_%08d", id),
		fmt.Sprintf("bench%d", id),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("sign token: %w", err)
	}

	scheme := "ws"
	if cfg.tls {
		scheme = "wss"
	}
	u := url.URL{
		Scheme:   scheme,
		Host:     cfg.addr,
		Path:     "/ws",
		RawQuery: "token=" + token,
	}
	wsURL := u.String()

	t0 := time.Now()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	return conn, time.Since(t0), err
}

// ── Workers ───────────────────────────────────────────────────────────────────

// runPersistentConn maintains one WebSocket connection for the full benchmark
// duration, sending messages at cfg.msgRate and measuring ack latency.
func runPersistentConn(cfg *benchConfig, m *benchMetrics, id int, done <-chan struct{}) {
	atomic.AddInt64(&m.connAttempts, 1)

	conn, connTime, err := dialGateway(cfg, id)
	if err != nil {
		atomic.AddInt64(&m.connErrors, 1)
		return
	}
	m.recordConnTime(connTime)
	atomic.AddInt64(&m.activeConns, 1)
	defer func() {
		atomic.AddInt64(&m.activeConns, -1)
		_ = conn.Close()
	}()

	room := ""
	if cfg.msgRate > 0 {
		room = cfg.roomIDs[id%len(cfg.roomIDs)]
		_ = conn.WriteJSON(wsClientMsg{"join_room", map[string]string{"room_id": room}})
	}

	// Pending ack queue — FIFO of send timestamps.
	// The gateway processes messages and sends acks in order per connection,
	// so matching by FIFO position is correct.
	var (
		pendQ  []time.Time
		pendMu sync.Mutex
	)

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			// Gateway may batch multiple JSON objects separated by '\n'.
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			for _, line := range splitLines(raw) {
				var msg wsServerMsg
				if json.Unmarshal(line, &msg) != nil {
					continue
				}
				switch msg.Type {
				case "ack":
					pendMu.Lock()
					if len(pendQ) > 0 {
						sent := pendQ[0]
						pendQ = pendQ[1:]
						pendMu.Unlock()
						m.recordMsgLatency(time.Since(sent))
					} else {
						pendMu.Unlock()
					}
					atomic.AddInt64(&m.msgAcked, 1)
				case "error":
					atomic.AddInt64(&m.msgFailed, 1)
				}
			}
		}
	}()

	if cfg.msgRate <= 0 {
		// Hold connection without sending messages
		select {
		case <-done:
		case <-readDone:
		}
		_ = conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		return
	}

	interval := time.Duration(float64(time.Second) / cfg.msgRate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	seq := 0
	for {
		select {
		case <-done:
			_ = conn.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return
		case <-readDone:
			return
		case t := <-ticker.C:
			err := conn.WriteJSON(wsClientMsg{
				Type: "send_message",
				Payload: map[string]interface{}{
					"room_id": room,
					"content": fmt.Sprintf("bench id=%d seq=%d", id, seq),
					"type":    "text",
				},
			})
			if err != nil {
				atomic.AddInt64(&m.msgFailed, 1)
				return
			}
			pendMu.Lock()
			pendQ = append(pendQ, t)
			pendMu.Unlock()
			atomic.AddInt64(&m.msgSent, 1)
			seq++
		}
	}
}

// runChurnConn repeatedly connects and immediately disconnects to benchmark
// connection establishment throughput. Used by -mode=connect.
func runChurnConn(cfg *benchConfig, m *benchMetrics, id int, done <-chan struct{}) {
	for {
		select {
		case <-done:
			return
		default:
		}

		atomic.AddInt64(&m.connAttempts, 1)
		conn, connTime, err := dialGateway(cfg, id)
		if err != nil {
			atomic.AddInt64(&m.connErrors, 1)
			select {
			case <-done:
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		m.recordConnTime(connTime)
		atomic.AddInt64(&m.activeConns, 1)

		// Hold briefly (50–200ms) before disconnecting
		hold := time.Duration(50+id%150) * time.Millisecond
		select {
		case <-done:
			_ = conn.Close()
			atomic.AddInt64(&m.activeConns, -1)
			return
		case <-time.After(hold):
		}

		_ = conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		_ = conn.Close()
		atomic.AddInt64(&m.activeConns, -1)
	}
}

// splitLines splits a raw WebSocket frame on '\n' to handle gateway batching.
func splitLines(data []byte) [][]byte {
	var lines [][]byte
	start := 0
	for i, b := range data {
		if b == '\n' {
			if i > start {
				lines = append(lines, data[start:i])
			}
			start = i + 1
		}
	}
	if start < len(data) {
		lines = append(lines, data[start:])
	}
	return lines
}

// ── Output ────────────────────────────────────────────────────────────────────

const (
	ansiReset  = "\033[0m"
	ansiBold   = "\033[1m"
	ansiBlue   = "\033[34m"
	ansiGreen  = "\033[32m"
	ansiYellow = "\033[33m"
	ansiRed    = "\033[31m"
	ansiCyan   = "\033[36m"
	ansiGray   = "\033[90m"
	divider    = "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
)

func fmtMS(ms float64) string {
	switch {
	case ms < 1.0:
		return fmt.Sprintf("%.2fms", ms)
	case ms < 100:
		return fmt.Sprintf("%.1fms", ms)
	default:
		return fmt.Sprintf("%.0fms", ms)
	}
}

func latColor(ms, warn, crit float64) string {
	if ms >= crit {
		return ansiRed
	}
	if ms >= warn {
		return ansiYellow
	}
	return ansiGreen
}

func printStatRow(label string, ps perfStats, warn, crit float64) {
	if ps.n == 0 {
		fmt.Printf("    %-26s  %sno data%s\n", label, ansiGray, ansiReset)
		return
	}
	c95 := latColor(ps.p95, warn, crit)
	c99 := latColor(ps.p99, warn, crit)
	fmt.Printf("    %-26s  n=%-6d  min=%-8s  p50=%-8s  p95=%s%-8s%s  p99=%s%-8s%s  max=%s\n",
		label, ps.n,
		fmtMS(ps.min), fmtMS(ps.p50),
		c95, fmtMS(ps.p95), ansiReset,
		c99, fmtMS(ps.p99), ansiReset,
		fmtMS(ps.max),
	)
}

func printProgress(m *benchMetrics, elapsed time.Duration) {
	sent := atomic.LoadInt64(&m.msgSent)
	acked := atomic.LoadInt64(&m.msgAcked)
	active := atomic.LoadInt64(&m.activeConns)
	errs := atomic.LoadInt64(&m.connErrors) + atomic.LoadInt64(&m.msgFailed)

	_, ml := m.snapshot()
	ps := calcStats(ml)
	p99Str := "—       "
	if ps.n > 0 {
		p99Str = fmt.Sprintf("%-8s", fmtMS(ps.p99))
	}

	fmt.Printf("\r%s[%5s]%s  conns=%s%-5d%s  sent=%-7d  acked=%-7d  p99=%s  errors=%d        ",
		ansiGray, elapsed.Round(time.Second), ansiReset,
		ansiCyan, active, ansiReset,
		sent, acked, p99Str, errs,
	)
}

func printFinalReport(cfg *benchConfig, m *benchMetrics, elapsed time.Duration) {
	ct, ml := m.snapshot()
	connStats := calcStats(ct)
	latStats := calcStats(ml)

	sent := atomic.LoadInt64(&m.msgSent)
	acked := atomic.LoadInt64(&m.msgAcked)
	failed := atomic.LoadInt64(&m.msgFailed)
	cAttempts := atomic.LoadInt64(&m.connAttempts)
	cErrors := atomic.LoadInt64(&m.connErrors)

	var throughput float64
	if s := elapsed.Seconds(); s > 0 {
		throughput = float64(sent) / s
	}

	errPct := 0.0
	if total := sent + cErrors; total > 0 {
		errPct = float64(failed+cErrors) / float64(total) * 100
	}

	// Clear the progress line
	fmt.Print("\r                                                                              \r")

	fmt.Println()
	fmt.Printf("  %s%s%s\n", ansiBold, divider, ansiReset)
	fmt.Printf("  %s%sMegaChat WebSocket Benchmark%s  v%s\n", ansiBold, ansiBlue, ansiReset, toolVersion)
	fmt.Printf("  %s\n", divider)

	mode := "persistent"
	if cfg.churn {
		mode = "churn (connect/disconnect)"
	}
	fmt.Printf("  gateway    %s%s%s\n", ansiCyan, cfg.addr, ansiReset)
	fmt.Printf("  mode       %s  conns=%d  rooms=%d  msg_rate=%.1f/s/conn\n",
		mode, cfg.conns, cfg.rooms, cfg.msgRate)
	fmt.Printf("  elapsed    %v  (ramp-up: %v)\n",
		elapsed.Round(time.Millisecond), cfg.rampUp)

	fmt.Printf("\n  %s── Connection Establishment%s\n", ansiBold, ansiReset)
	printStatRow("connect_time_ms", connStats, 200, 500)

	if cfg.msgRate > 0 {
		fmt.Printf("\n  %s── Message Latency  (client send → ack received)%s\n", ansiBold, ansiReset)
		printStatRow("msg_latency_ms", latStats, 50, 100)
	}

	fmt.Printf("\n  %s── Throughput%s\n", ansiBold, ansiReset)
	fmt.Printf("    msgs sent       %-10d\n", sent)
	fmt.Printf("    msgs acked      %-10d\n", acked)
	fmt.Printf("    msgs failed     %-10d\n", failed)
	if cfg.msgRate > 0 {
		fmt.Printf("    throughput      %.1f msg/s\n", throughput)
	}
	fmt.Printf("    conn attempts   %-10d\n", cAttempts)
	fmt.Printf("    conn errors     %-10d\n", cErrors)

	fmt.Printf("\n  %s── Thresholds%s\n", ansiBold, ansiReset)
	threshold := func(label string, actual, limit float64, unit string) {
		ok := actual <= limit
		sym := ansiGreen + "  PASS" + ansiReset
		if !ok {
			sym = ansiRed + "  FAIL" + ansiReset
		}
		fmt.Printf("    %s  %s%-36s%s  actual=%.2f%s  limit=%.2f%s\n",
			sym, ansiBold, label, ansiReset,
			actual, unit, limit, unit)
	}
	threshold("connect p95 < 500ms", connStats.p95, 500, "ms")
	if cfg.msgRate > 0 {
		threshold("latency p99 < 100ms", latStats.p99, 100, "ms")
	}
	threshold("error rate  < 1%", errPct, 1, "%")

	fmt.Printf("\n  %s%s%s\n\n", ansiBold, divider, ansiReset)
}

// ── Main ─────────────────────────────────────────────────────────────────────

func main() {
	addr := flag.String("addr", "localhost:8080", "Gateway host:port")
	conns := flag.Int("conns", 100, "Concurrent connections")
	dur := flag.Duration("duration", 30*time.Second, "Benchmark duration (e.g. 30s, 2m)")
	ramp := flag.Duration("ramp", 5*time.Second, "Ramp-up duration")
	rooms := flag.Int("rooms", 10, "Rooms to distribute connections across")
	msgRate := flag.Float64("msg-rate", 1.0, "Messages/sec per connection (0=no messages)")
	secret := flag.String("secret", "change-me-in-production", "JWT signing secret (must match gateway JWT_SECRET)")
	report := flag.Duration("report", 5*time.Second, "Progress report interval")
	mode := flag.String("mode", "", "Preset: latency | throughput | connect | soak")
	useTLS := flag.Bool("tls", false, "Use WSS (TLS)")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "wsbench v%s — WebSocket benchmark tool for MegaChat\n\n", toolVersion)
		fmt.Fprintf(os.Stderr, "Usage:\n")
		fmt.Fprintf(os.Stderr, "  go run ./cmd/wsbench [flags]\n\n")
		fmt.Fprintf(os.Stderr, "Preset modes (override with individual flags):\n")
		fmt.Fprintf(os.Stderr, "  -mode=latency     50 conns, 1 msg/s  — measures round-trip ack latency\n")
		fmt.Fprintf(os.Stderr, "  -mode=throughput  200 conns, 20 msg/s — measures max message throughput\n")
		fmt.Fprintf(os.Stderr, "  -mode=connect     300 conns, churn   — measures connection establishment rate\n")
		fmt.Fprintf(os.Stderr, "  -mode=soak        1000 conns, 2 msg/s — sustained load test\n\n")
		fmt.Fprintf(os.Stderr, "Flags:\n")
		flag.PrintDefaults()
	}
	roomIDs := flag.String("room-ids", "", "Comma-separated existing rooms; add bench_00000000, bench_00000001, ... as members before messaging")
	flag.Parse()

	// Track which flags were explicitly provided so mode presets don't clobber them
	explicit := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })

	cfg := &benchConfig{
		addr:     *addr,
		conns:    *conns,
		duration: *dur,
		rampUp:   *ramp,
		rooms:    *rooms,
		msgRate:  *msgRate,
		secret:   *secret,
		report:   *report,
		tls:      *useTLS,
	}

	// Apply mode preset for flags the user didn't set explicitly
	type preset struct {
		conns   int
		msgRate float64
		churn   bool
	}
	presets := map[string]preset{
		"latency":    {50, 1.0, false},
		"throughput": {200, 20.0, false},
		"connect":    {300, 0.0, true},
		"soak":       {1000, 2.0, false},
	}
	if p, ok := presets[*mode]; ok {
		if !explicit["conns"] {
			cfg.conns = p.conns
		}
		if !explicit["msg-rate"] {
			cfg.msgRate = p.msgRate
		}
		cfg.churn = p.churn
	}

	for _, id := range strings.Split(*roomIDs, ",") {
		if id = strings.TrimSpace(id); id != "" {
			cfg.roomIDs = append(cfg.roomIDs, id)
		}
	}
	if cfg.msgRate > 0 && len(cfg.roomIDs) == 0 {
		fmt.Fprintln(os.Stderr, "message benchmarks require -room-ids and pre-provisioned membership for each bench user")
		os.Exit(2)
	}
	if len(cfg.roomIDs) > 0 {
		cfg.rooms = len(cfg.roomIDs)
	}
	if cfg.rooms <= 0 {
		cfg.rooms = 1
	}
	if cfg.conns <= 0 {
		cfg.conns = 1
	}

	fmt.Printf("\n  %s%sMegaChat wsbench%s v%s\n", ansiBold, ansiBlue, ansiReset, toolVersion)
	fmt.Printf("  gateway=%s  conns=%d  duration=%v  ramp=%v  msg_rate=%.1f/s\n\n",
		cfg.addr, cfg.conns, cfg.duration, cfg.rampUp, cfg.msgRate)

	m := &benchMetrics{}
	done := make(chan struct{})
	var wg sync.WaitGroup

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

	start := time.Now()

	// Ramp-up: launch workers gradually over cfg.rampUp
	go func() {
		delay := time.Duration(0)
		if cfg.conns > 1 && cfg.rampUp > 0 {
			delay = cfg.rampUp / time.Duration(cfg.conns)
		}
		for i := 0; i < cfg.conns; i++ {
			select {
			case <-done:
				return
			default:
			}
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				if cfg.churn {
					runChurnConn(cfg, m, id, done)
				} else {
					runPersistentConn(cfg, m, id, done)
				}
			}(i)
			if delay > 0 {
				time.Sleep(delay)
			}
		}
	}()

	reportTicker := time.NewTicker(cfg.report)
	defer reportTicker.Stop()
	deadline := time.NewTimer(cfg.duration)
	defer deadline.Stop()

loop:
	for {
		select {
		case <-reportTicker.C:
			printProgress(m, time.Since(start))
		case <-deadline.C:
			break loop
		case sig := <-sigs:
			fmt.Printf("\n  received %v — stopping early\n", sig)
			break loop
		}
	}

	close(done)
	wg.Wait()

	printFinalReport(cfg, m, time.Since(start))
}
