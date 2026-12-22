// Package gen simulates card traffic with labelled fraud campaigns.
//
// The simulation runs on a virtual clock and is fully determined by its seed,
// so any result in the README can be reproduced byte for byte.
package gen

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"

	"github.com/wenayy/tapguard/internal/event"
)

type city struct {
	name     string
	lat, lon float64
}

var cities = []city{
	{"Mumbai", 19.076, 72.877}, {"Delhi", 28.704, 77.102}, {"Bengaluru", 12.971, 77.594},
	{"Hyderabad", 17.385, 78.486}, {"Chennai", 13.082, 80.270}, {"Kolkata", 22.572, 88.363},
	{"Pune", 18.520, 73.856}, {"Jaipur", 26.912, 75.787}, {"Lucknow", 26.846, 80.946},
	{"Dehradun", 30.316, 78.032}, {"Prayagraj", 25.435, 81.846}, {"Kochi", 9.931, 76.267},
}

var mccs = []string{"5411", "5812", "5541", "5732", "4121", "5999", "5311"}

// Config controls the simulation.
type Config struct {
	Seed          int64
	Cards         int
	Merchants     int
	StartMs       int64
	EventsPerSec  float64 // rate on the virtual clock
	CampaignRate  float64 // chance that a normal transaction starts a fraud campaign
	DuplicateRate float64
	MalformedRate float64
}

// DefaultConfig gives about eight virtual days for 500k events.
func DefaultConfig() Config {
	return Config{
		Seed: 42, Cards: 5000, Merchants: 800, StartMs: 1767225600000,
		EventsPerSec: 0.7, CampaignRate: 0.0012, DuplicateRate: 0.001, MalformedRate: 0.0005,
	}
}

type card struct {
	token    string
	home     int
	at       int
	mu       float64 // log of the typical spend
	lastMs   int64
	lastCity int
}

// Record is one line on the wire. Label is set for fraudulent transactions.
type Record struct {
	Key   string
	Value []byte
	Label *event.Label
}

type pending struct {
	emitMs int64
	seq    int
	rec    Record
}

type queue []pending

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].emitMs != q[j].emitMs {
		return q[i].emitMs < q[j].emitMs
	}
	return q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(pending)) }
func (q *queue) Pop() any {
	old := *q
	n := len(old)
	x := old[n-1]
	*q = old[:n-1]
	return x
}

// Generator produces records in the order a broker would receive them, which
// is not the order in which the transactions happened.
type Generator struct {
	cfg       Config
	rng       *rand.Rand
	cards     []card
	nowMs     float64
	seq       int
	txns      int
	campaigns int
	q         queue
}

func New(cfg Config) *Generator {
	g := &Generator{cfg: cfg, rng: rand.New(rand.NewSource(cfg.Seed)), nowMs: float64(cfg.StartMs)}
	g.cards = make([]card, cfg.Cards)
	for i := range g.cards {
		h := g.rng.Intn(len(cities))
		g.cards[i] = card{
			token: fmt.Sprintf("tok_%08x", uint32(i)*2654435761), home: h, at: h, lastCity: h,
			mu: math.Log(40000) + g.rng.NormFloat64()*0.6,
		}
	}
	return g
}

// Next returns the next record to put on the wire.
func (g *Generator) Next() Record {
	// Keep simulating until the head of the queue can no longer be overtaken.
	for len(g.q) == 0 || float64(g.q[0].emitMs) > g.nowMs {
		g.step()
	}
	return heap.Pop(&g.q).(pending).rec
}

func (g *Generator) step() {
	g.nowMs += g.rng.ExpFloat64() / g.cfg.EventsPerSec * 1000
	now := int64(g.nowMs)
	c := &g.cards[g.rng.Intn(len(g.cards))]
	g.maybeTravel(c, now)

	n := 1
	if g.rng.Float64() < 0.01 { // a real person can also pay several times in a row
		n = 2 + g.rng.Intn(3)
	}
	t := now
	for i := 0; i < n; i++ {
		amount := g.amount(c)
		if g.rng.Float64() < 0.002 { // a laptop, a flight, a wedding
			amount = int64(float64(amount) * (6 + 8*g.rng.Float64()))
		}
		g.emit(c, t, c.at, amount, g.channel(), nil)
		t += 15000 + g.rng.Int63n(45000)
	}
	c.lastMs, c.lastCity = t, c.at

	if g.rng.Float64() < g.cfg.CampaignRate {
		g.campaign(c, t+60000)
	}
}

// maybeTravel moves an honest cardholder, but only when a flight would fit in
// the time since the last payment. Some of these trips are tight on purpose.
func (g *Generator) maybeTravel(c *card, now int64) {
	if g.rng.Float64() > 0.03 {
		return
	}
	dst := g.rng.Intn(len(cities))
	if c.at != c.home {
		dst = c.home
	}
	km := haversine(cities[c.at], cities[dst])
	needMs := (km/750 + 0.75) * 3600 * 1000
	if float64(now-c.lastMs) > needMs {
		c.at = dst
	}
}

func (g *Generator) campaign(c *card, t int64) {
	g.campaigns++
	id := fmt.Sprintf("cmp_%06d", g.campaigns)
	label := func(s string) *event.Label { return &event.Label{CampaignID: id, Scenario: s} }
	switch p := g.rng.Float64(); {
	case p < 0.35: // small probes, then the cash-out
		for i, n := 0, 3+g.rng.Intn(4); i < n; i++ {
			g.emit(c, t, c.at, 100+g.rng.Int63n(4000), event.ChannelEcom, label("card_testing"))
			t += 5000 + g.rng.Int63n(35000)
		}
		g.emit(c, t, c.at, 800000+g.rng.Int63n(4000000), event.ChannelEcom, label("card_testing"))
	case p < 0.60: // drain the card fast
		for i, n := 0, 6+g.rng.Intn(7); i < n; i++ {
			g.emit(c, t, c.at, g.amount(c), event.ChannelEcom, label("velocity"))
			t += 1000 + g.rng.Int63n(6000)
		}
	case p < 0.85: // cloned card used in another city
		g.emit(c, t, c.at, g.amount(c), event.ChannelPOS, nil)
		far := g.rng.Intn(len(cities))
		for haversine(cities[c.at], cities[far]) < 400 {
			far = g.rng.Intn(len(cities))
		}
		t += 120000 + g.rng.Int63n(1500000)
		for i, n := 0, 1+g.rng.Intn(2); i < n; i++ {
			g.emit(c, t, far, g.amount(c)*2, event.ChannelPOS, label("cloned_card"))
			t += 90000 + g.rng.Int63n(200000)
		}
	default: // one quiet purchase that looks almost normal
		g.emit(c, t, c.at, int64(float64(g.amount(c))*(1.5+1.5*g.rng.Float64())), event.ChannelEcom, label("stealth"))
	}
}

func (g *Generator) emit(c *card, t int64, where int, amount int64, channel string, l *event.Label) {
	g.txns++
	loc := cities[where]
	txn := event.Transaction{
		SchemaVersion: event.SchemaVersion, TxnID: fmt.Sprintf("txn_%010d", g.txns), CardToken: c.token,
		MerchantID: fmt.Sprintf("mer_%05d", g.rng.Intn(g.cfg.Merchants)), MCC: mccs[g.rng.Intn(len(mccs))],
		AmountMinor: amount, Currency: "INR", Channel: channel,
		Lat:         round4(loc.lat + g.rng.NormFloat64()*0.05),
		Lon:         round4(loc.lon + g.rng.NormFloat64()*0.05),
		EventTimeMs: t,
	}
	if l != nil {
		l.TxnID = txn.TxnID
	}
	body, _ := json.Marshal(txn)

	// Network delay: most events arrive in order, some seconds late, a few very late.
	delay := int64(0)
	switch p := g.rng.Float64(); {
	case p < 0.001:
		delay = 900000 + g.rng.Int63n(3600000)
	case p < 0.02:
		delay = 1000 + g.rng.Int63n(4000)
	}
	g.push(t+delay, Record{Key: c.token, Value: body, Label: l})
	if g.rng.Float64() < g.cfg.DuplicateRate { // producer retry
		g.push(t+delay+500, Record{Key: c.token, Value: body})
	}
	if g.rng.Float64() < g.cfg.MalformedRate {
		g.push(t+delay+1, Record{Key: c.token, Value: g.corrupt(txn, body)})
	}
}

func (g *Generator) corrupt(txn event.Transaction, body []byte) []byte {
	switch g.rng.Intn(3) {
	case 0:
		return body[:len(body)/2] // truncated
	case 1:
		txn.AmountMinor = -txn.AmountMinor
	default:
		txn.SchemaVersion = 99
	}
	txn.TxnID = "bad_" + txn.TxnID
	b, _ := json.Marshal(txn)
	return b
}

func (g *Generator) push(emitMs int64, r Record) {
	g.seq++
	heap.Push(&g.q, pending{emitMs: emitMs, seq: g.seq, rec: r})
}

func (g *Generator) amount(c *card) int64 {
	return int64(math.Exp(c.mu+g.rng.NormFloat64()*0.5)) + 100
}

func (g *Generator) channel() string {
	switch p := g.rng.Float64(); {
	case p < 0.55:
		return event.ChannelPOS
	case p < 0.62:
		return event.ChannelATM
	default:
		return event.ChannelEcom
	}
}

func round4(x float64) float64 { return math.Round(x*1e4) / 1e4 }

func haversine(a, b city) float64 {
	const r = 6371.0
	rad := math.Pi / 180
	dLat, dLon := (b.lat-a.lat)*rad, (b.lon-a.lon)*rad
	h := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(a.lat*rad)*math.Cos(b.lat*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * r * math.Asin(math.Sqrt(h))
}
