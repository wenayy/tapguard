# TapGuard

<p align="center"><img src="docs/banner.svg" alt="TapGuard: real-time card fraud detection on Kafka and Flink" width="100%"></p>

[![ci](https://github.com/wenayy/tapguard/actions/workflows/ci.yml/badge.svg)](https://github.com/wenayy/tapguard/actions/workflows/ci.yml)
![Flink](https://img.shields.io/badge/Flink-1.20-E6526F?style=flat-square&logo=apacheflink&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.9-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Java](https://img.shields.io/badge/Java-17-E76F00?style=flat-square&logo=openjdk&logoColor=white)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?style=flat-square&logo=go&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=flat-square&logo=python&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-555?style=flat-square)](LICENSE)

Real-time card fraud detection on Kafka and Apache Flink. TapGuard reads card payments as they happen,
keeps a small memory of every card, and flags a payment while the fraud is still going on.

[What it catches](#what-it-catches) · [Results](#results) · [Run it](#run-it) · [How it is tested](#how-it-is-tested) · [Design decisions](docs/decisions.md)

## How it works

```mermaid
flowchart LR
  gen[txgen<br/>Go] -->|transactions| K[(Kafka)]
  K --> P[parse + validate]
  subgraph F ["Flink job, Java"]
    P --> S[score<br/>state per card]
    R[rules] -. broadcast .-> S
    S --> W[merchant windows]
  end
  K -->|rules| R
  P -->|bad records| D[(transactions.dead)]
  S -->|too old| L[(transactions.late)]
  W --> M[(merchant-stats)]
  S --> A[(alerts)] --> sink[alertsink<br/>Go] --> PG[(Postgres)]
```

## What it catches

| Rule | Idea | Decision |
| --- | --- | --- |
| Impossible travel | Mumbai at 10:00, Delhi at 10:10, same physical card | block |
| Card testing | several tiny payments, then a big one | block |
| Velocity | 5 or more payments inside 60 seconds | review |
| Unusual amount | far above this card's own normal spend | review |

Every alert says why it fired and which version of the rules was active, for example
`["impossible_travel:1148km_in_10min"]`, `rules_version: 3`.

## Results

Measured on a 2-core, 8 GB Linux machine with one Flink JVM, except the full-stack row, which runs on GitHub Actions. Input and results are reproducible from a fixed seed.

| What | Result |
| --- | --- |
| Throughput, file replay | 3,000,000 events over 50,000 cards in 35 s including JVM start, about 85,000 events/s |
| Correctness | 1,507 of 1,507 alerts identical to an independent Python implementation |
| Recovery | 3 × `kill -9` mid-run, same 1,507 alerts, none lost and none repeated |
| Full stack in CI | 200,000 payments through live Kafka, Flink and Postgres, Flink worker killed mid-run: 550 of 550 alerts identical |
| Fraud campaigns caught | 464 of 542 (86%) |
| Precision | 100% for blocks, 70% for all alerts |

**Read the accuracy numbers with care.** The traffic is synthetic. The generator adds honest travellers,
shopping bursts and big one-off purchases to make it harder, but real fraud is less tidy. Two results are worth
knowing: the rules miss all 78 "stealth" campaigns, a single payment 1.5 to 3 times the usual amount, and every
false alert comes from the unusual-amount rule. That is why that rule can only ask for a review and never blocks.

## Run it

The full stack needs Docker, about 4 GB of memory, and Go:

```bash
make up                                                    # Kafka, Flink, Postgres
go run ./cmd/txgen -brokers localhost:29092 -labels /tmp/labels.ndjson \
    -live -rate 500 -cards 100000 -count 0                 # live traffic
docker compose exec postgres psql -U tapguard -c \
  "SELECT txn_id, decision, reasons FROM alerts ORDER BY detected_at DESC LIMIT 10"
```

Change a rule without restarting anything:

```bash
echo '{"version": 2, "velocityCount": 4}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic rules
```

Without Docker, the same job replays a file. You need Java 17 or newer, Go, Python, and `FLINK_HOME` pointing at Flink 1.20:

```bash
make job replay verify evaluate crash-test
```

## How it is tested

- **Two implementations, one answer.** The rules exist twice: in Java for production and in Python as a reference.
  `tools/verify_flink.py` sends the same stream through both and compares every alert, reason, rejected record and
  merchant total. It has already caught a real ordering bug, see [decision 3](docs/decisions.md).
- **Crash test.** `tools/crash_test.py` kills the JVM with SIGKILL and restarts from the last checkpoint.
- **Messy input on purpose.** The generator sends duplicates, late events, reordered events and broken JSON.
- **Go services** are tested against a real Postgres and an in-memory Kafka broker, including redelivery after a crash.
- **Full stack.** `scripts/e2e.sh` runs Kafka, Flink and Postgres in Docker, kills the Flink worker half way, and
  compares what reached Postgres with the reference.

## Layout

```
cmd/, internal/   Go: traffic generator and the Kafka to Postgres writer
job/              Java: the Flink job
rules/            Python: reference rules and their tests
tools/            replay, verify, evaluate, crash test
docs/             design decisions and their trade-offs
```

## Known limits

- If the Flink **JobManager** dies, this Compose setup starts from the committed Kafka offsets with empty card
  memory, and can miss alerts that depend on earlier payments. A real deployment needs Flink high availability (Kubernetes or ZooKeeper) to keep it.
- The device, IP address and merchant risk are not used. They are what a stealth rule would need.
- Rules are thresholds and not a model. A model would be a fifth score next to the four rules.
