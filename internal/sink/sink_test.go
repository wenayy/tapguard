package sink

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/wenayy/tapguard/internal/gen"
	"github.com/wenayy/tapguard/internal/produce"
)

func testDB(t *testing.T) *sql.DB {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	db, err := sql.Open("postgres", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	schema, err := os.ReadFile("../../sql/001_alerts.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DROP TABLE IF EXISTS alerts;" + string(schema)); err != nil {
		t.Fatal(err)
	}
	return db
}

func alert(i int) Alert {
	return Alert{TxnID: fmt.Sprintf("txn_%d", i), CardToken: "tok", MerchantID: "mer", AmountMinor: 100,
		Decision: "BLOCK", Score: 90, Reasons: []string{"velocity:6_in_60s"}, RulesVersion: 1,
		EventTimeMs: 1767225600000, DetectedAtMs: 1767225600100}
}

func count(t *testing.T, db *sql.DB) (n int) {
	if err := db.QueryRow("SELECT count(*) FROM alerts").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestStoringTwiceChangesNothing(t *testing.T) {
	db := testDB(t)
	batch := []Alert{alert(1), alert(2)}
	for i, want := range []int64{2, 0} {
		if added, err := Store(context.Background(), db, batch); err != nil || added != want {
			t.Fatalf("round %d: added %d, want %d, err %v", i, added, want, err)
		}
	}
}

func TestBadBatchLeavesNoPartialRows(t *testing.T) {
	db := testDB(t)
	bad := alert(2)
	bad.AmountMinor = 0
	if _, err := Store(context.Background(), db, []Alert{alert(1), bad}); err == nil {
		t.Fatal("want an error")
	}
	if n := count(t, db); n != 0 {
		t.Fatalf("%d rows left behind", n)
	}
}

// A consumer that dies after writing rows but before committing its offsets is
// the worst case. The next one reads everything again.
func TestRedeliveryAfterCrash(t *testing.T) {
	db := testDB(t)
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "alerts"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	p, err := produce.NewClient(c.ListenAddrs())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	const n = 500
	var crashed []Alert
	for i := range n {
		a := alert(i)
		crashed = append(crashed, a)
		b, _ := json.Marshal(a)
		p.Produce(context.Background(), &kgo.Record{Topic: "alerts", Key: []byte(a.CardToken), Value: b}, nil)
	}
	p.Produce(context.Background(), &kgo.Record{Topic: "alerts", Value: []byte("{broken")}, nil)
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := Store(context.Background(), db, crashed[:300]); err != nil {
		t.Fatal(err)
	}

	cl, err := NewConsumer(c.ListenAddrs(), "alerts", "g")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cl, db) }()
	for count(t, db) < n && ctx.Err() == nil {
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := count(t, db); got != n {
		t.Fatalf("%d rows, want %d", got, n)
	}
}

func TestProducerDeliversEveryRecordOnceAndKeepsCardOrder(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(6, "transactions"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	p, err := produce.NewClient(c.ListenAddrs())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	const n = 20000
	g := gen.New(gen.DefaultConfig())
	want := map[string][]string{}
	next := func() gen.Record {
		r := g.Next()
		want[r.Key] = append(want[r.Key], string(r.Value))
		return r
	}
	if acked, err := produce.Run(context.Background(), p, "transactions", next, n, 0); err != nil || acked != n {
		t.Fatalf("confirmed %d of %d: %v", acked, n, err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.ConsumeTopics("transactions"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	got := map[string][]string{}
	for total := 0; total < n; {
		f := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of %d", total, n)
		}
		f.EachRecord(func(r *kgo.Record) {
			got[string(r.Key)] = append(got[string(r.Key)], string(r.Value))
			total++
		})
	}
	for card, w := range want {
		if fmt.Sprint(got[card]) != fmt.Sprint(w) {
			t.Fatalf("records of %s arrived out of order", card)
		}
	}
}
