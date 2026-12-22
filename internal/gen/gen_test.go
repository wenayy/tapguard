package gen

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/wenayy/tapguard/internal/event"
)

func TestSameSeedSameStream(t *testing.T) {
	a, b := New(DefaultConfig()), New(DefaultConfig())
	for i := 0; i < 20000; i++ {
		x, y := a.Next(), b.Next()
		if !bytes.Equal(x.Value, y.Value) {
			t.Fatalf("record %d differs between two runs with the same seed", i)
		}
	}
}

func TestStreamHasTheMessinessItPromises(t *testing.T) {
	g := New(DefaultConfig())
	seen := map[string]bool{}
	var dup, bad, disorder, fraud int
	var maxTs int64
	for i := 0; i < 100000; i++ {
		r := g.Next()
		if r.Label != nil {
			fraud++
		}
		var txn event.Transaction
		if json.Unmarshal(r.Value, &txn) != nil || txn.AmountMinor < 0 || txn.SchemaVersion != 1 {
			bad++
			continue
		}
		if seen[txn.TxnID] {
			dup++
		}
		seen[txn.TxnID] = true
		if txn.EventTimeMs < maxTs {
			disorder++
		}
		maxTs = max(maxTs, txn.EventTimeMs)
		if r.Key != txn.CardToken {
			t.Fatal("record must be keyed by card so one card stays in one partition")
		}
	}
	if dup == 0 || bad == 0 || disorder == 0 || fraud == 0 {
		t.Fatalf("dup=%d bad=%d disorder=%d fraud=%d, want all above zero", dup, bad, disorder, fraud)
	}
	if share := float64(fraud) / 100000; share > 0.02 {
		t.Fatalf("fraud share %.3f is unrealistically high", share)
	}
}

func TestLabelsNeverReachTheWire(t *testing.T) {
	g := New(DefaultConfig())
	for i := 0; i < 50000; i++ {
		r := g.Next()
		if bytes.Contains(r.Value, []byte("campaign")) || bytes.Contains(r.Value, []byte("scenario")) {
			t.Fatal("ground truth leaked into the event payload")
		}
	}
}
