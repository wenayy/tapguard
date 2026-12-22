// Command alertsink copies alerts from Kafka to Postgres.
package main

import (
	"context"
	"database/sql"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/wenayy/tapguard/internal/sink"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	cl, err := sink.NewConsumer(strings.Split(os.Getenv("KAFKA_BROKERS"), ","), "alerts", "alertsink")
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	if err := sink.Run(ctx, cl, db); err != nil {
		log.Fatal(err) // the container restarts and resumes from the last committed offset
	}
}
