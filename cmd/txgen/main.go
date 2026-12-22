// Command txgen generates card transactions into Kafka or a file.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/wenayy/tapguard/internal/event"
	"github.com/wenayy/tapguard/internal/gen"
	"github.com/wenayy/tapguard/internal/produce"
)

func main() {
	cfg := gen.DefaultConfig()
	brokers := flag.String("brokers", "", "comma separated Kafka brokers; empty writes to -out")
	topic := flag.String("topic", "transactions", "Kafka topic")
	out := flag.String("out", "data/transactions.ndjson", "output file when -brokers is empty")
	labels := flag.String("labels", "data/labels.ndjson", "ground truth file for tools/evaluate.py")
	count := flag.Int("count", 500000, "records to send, 0 for endless")
	rate := flag.Float64("rate", 0, "records per second, 0 for as fast as possible")
	live := flag.Bool("live", false, "start the virtual clock now and run it at -rate")
	flag.Int64Var(&cfg.Seed, "seed", cfg.Seed, "random seed")
	flag.IntVar(&cfg.Cards, "cards", cfg.Cards, "number of cards")
	flag.Parse()

	if *live {
		if *rate <= 0 {
			log.Fatal("-live needs a -rate")
		}
		cfg.StartMs, cfg.EventsPerSec = time.Now().UnixMilli(), *rate
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	lf, err := os.Create(*labels)
	if err != nil {
		log.Fatal(err)
	}
	lw := bufio.NewWriter(lf)
	defer lf.Close()
	defer lw.Flush()

	g := gen.New(cfg)
	next := func() gen.Record {
		r := g.Next()
		if r.Label != nil {
			writeLabel(lw, r.Label)
		}
		return r
	}

	start := time.Now()
	var sent int64
	if *brokers != "" {
		cl, err := produce.NewClient(strings.Split(*brokers, ","))
		if err != nil {
			log.Fatal(err)
		}
		defer cl.Close()
		if sent, err = produce.Run(ctx, cl, *topic, next, *count, *rate); err != nil {
			log.Fatalf("produce: %v (confirmed %d)", err, sent)
		}
	} else {
		f, err := os.Create(*out)
		if err != nil {
			log.Fatal(err)
		}
		w := bufio.NewWriterSize(f, 1<<20)
		for ; sent < int64(*count) && ctx.Err() == nil; sent++ {
			w.Write(next().Value)
			w.WriteByte('\n')
		}
		if err := w.Flush(); err != nil {
			log.Fatal(err)
		}
		f.Close()
	}
	el := time.Since(start).Seconds()
	log.Printf("sent %d records in %.1fs (%.0f/s)", sent, el, float64(sent)/el)
}

func writeLabel(w *bufio.Writer, l *event.Label) {
	b, _ := json.Marshal(l)
	w.Write(b)
	w.WriteByte('\n')
}
