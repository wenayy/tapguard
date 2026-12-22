// Package sink stores alerts in Postgres.
package sink

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/lib/pq"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Alert is what the Flink job writes to the alerts topic.
type Alert struct {
	TxnID        string   `json:"txn_id"`
	CardToken    string   `json:"card_token"`
	MerchantID   string   `json:"merchant_id"`
	AmountMinor  int64    `json:"amount_minor"`
	Decision     string   `json:"decision"`
	Score        int      `json:"score"`
	Reasons      []string `json:"reasons"`
	RulesVersion int      `json:"rules_version"`
	EventTimeMs  int64    `json:"event_time_ms"`
	DetectedAtMs int64    `json:"detected_at_ms"`
}

// Store inserts a batch in one transaction and returns how many rows were new.
// Rows that are already there are left alone, so storing a batch twice is safe.
func Store(ctx context.Context, db *sql.DB, batch []Alert) (int64, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO alerts (txn_id, card_token, merchant_id, amount_minor, decision, score, reasons,
		                    rules_version, event_time, detected_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (txn_id) DO NOTHING`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	var added int64
	for _, a := range batch {
		res, err := stmt.ExecContext(ctx, a.TxnID, a.CardToken, a.MerchantID, a.AmountMinor, a.Decision, a.Score,
			pq.Array(a.Reasons), a.RulesVersion, time.UnixMilli(a.EventTimeMs), time.UnixMilli(a.DetectedAtMs))
		if err != nil {
			return 0, fmt.Errorf("alert %s: %w", a.TxnID, err)
		}
		n, _ := res.RowsAffected()
		added += n
	}
	return added, tx.Commit()
}

// NewConsumer reads only committed records and leaves offset commits to Run.
// Alerts are written at-least-once today, so a repeat can arrive and Write drops it
// by primary key. Read-committed keeps this correct if that topic becomes transactional.
func NewConsumer(brokers []string, topic, group string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.DisableAutoCommit(),
	)
}

// Run copies alerts until ctx ends. Offsets are committed only after the rows
// are in Postgres: a crash in between means a batch is read again, and the
// primary key drops the repeats.
func Run(ctx context.Context, cl *kgo.Client, db *sql.DB) error {
	for {
		fetches := cl.PollRecords(ctx, 1000)
		if ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return fmt.Errorf("fetch %s: %w", errs[0].Topic, errs[0].Err)
		}
		var batch []Alert
		fetches.EachRecord(func(r *kgo.Record) {
			var a Alert
			if err := json.Unmarshal(r.Value, &a); err != nil {
				log.Printf("skipping unreadable alert at partition %d offset %d: %v", r.Partition, r.Offset, err)
				return
			}
			batch = append(batch, a)
		})
		if len(batch) > 0 {
			added, err := Store(ctx, db, batch)
			if err != nil {
				return err
			}
			log.Printf("stored %d alerts, %d already known", added, int64(len(batch))-added)
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			return err
		}
	}
}
