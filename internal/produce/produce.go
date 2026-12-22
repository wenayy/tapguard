// Package produce writes generated records to Kafka.
package produce

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/wenayy/tapguard/internal/gen"
)

// NewClient returns an idempotent producer: retries inside a session cannot
// create duplicates, and acks=all means a confirmed write survives a broker loss.
func NewClient(brokers []string, opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	}
	return kgo.NewClient(append(base, opts...)...)
}

// Run sends count records (0 means until ctx ends) at rate per second (0 means
// as fast as possible) and returns how many the brokers confirmed.
func Run(ctx context.Context, cl *kgo.Client, topic string, next func() gen.Record, count int, rate float64) (int64, error) {
	var acked atomic.Int64
	var failed atomic.Pointer[error]
	start := time.Now()
	for i := 0; (count == 0 || i < count) && ctx.Err() == nil && failed.Load() == nil; i++ {
		if rate > 0 {
			due := start.Add(time.Duration(float64(i) / rate * float64(time.Second)))
			if d := time.Until(due); d > 0 {
				select {
				case <-time.After(d):
				case <-ctx.Done():
				}
			}
		}
		r := next()
		cl.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte(r.Key), Value: r.Value}, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.CompareAndSwap(nil, &err)
				return
			}
			acked.Add(1)
		})
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.Flush(flushCtx); err != nil {
		return acked.Load(), err
	}
	if e := failed.Load(); e != nil && ctx.Err() == nil {
		return acked.Load(), *e
	}
	return acked.Load(), nil
}
