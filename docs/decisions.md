# Design decisions

Each entry says what was chosen, why, and what it costs.

## 1. Java for the Flink job, not PyFlink

The first version was PyFlink. It handled about **535 events/s** on the test machine. Profiling showed the time went
into state access: in PyFlink the state lives in the JVM, so each read and write from Python is a blocking gRPC call.
Bigger caches, separate worker processes and a different state backend did not change the picture. The Java version
keeps state in the same process and handles about 85,000 events/s.

Cost: two languages. The Python rules were kept as the reference implementation, which turned out to be the best
test in the project.

## 2. State on the heap, not in RocksDB

| Backend | 500,000 events, including startup |
| --- | --- |
| hashmap (heap) | 12 s |
| rocksdb (disk) | 70 s |

RocksDB must turn a card's history into bytes and back for every payment. One card holds at most 64 short entries, so
the active cards of a mid-sized issuer fit in memory. Cost: state is limited by RAM and checkpoints are full copies.
`--state-backend rocksdb` switches over when that hurts.

## 3. Nothing may reorder the payments of one card

Kafka keeps order inside a partition, and records are keyed by card, so order is safe up to Flink. The first Java
version then lost it: the parser ran with more parallel copies than the source, Flink dealt records round-robin, and
payments of one card overtook each other. Nothing crashed. The comparison with the reference showed 1,222 alerts
instead of 1,507. The fix is one rule: everything before `keyBy` runs with the parallelism of the source.

## 4. Different delivery guarantees for different topics

Exactly-once in Kafka uses transactions, and readers see the data only after the next checkpoint, here up to 5 seconds
later. For a fraud alert that is a long time.

- **alerts: at-least-once.** A repeat is harmless because Postgres has the transaction id as primary key.
- **merchant-stats, dead letters, late events: exactly-once.** Merchant rows are summed, so a repeat would be
  counted twice.

## 5. Two meanings of "late"

- **For a card:** more than 5 minutes behind that card's newest payment. This depends only on the data, so a replay
  gives the same answer every time.
- **For a merchant window:** behind Flink's watermark, which depends on all cards. The event is not dropped. It
  becomes a small extra row for the same window, and readers add the rows up.

## 6. What a card remembers

- **Only approved payments update "normal spend".** Otherwise a thief could raise the average step by step.
- **A blocked payment does not move the card on the map.** Otherwise a clone blocked in Delhi would get the real owner
  blocked in Mumbai.
- **Spend is tracked with Welford's method**, three numbers per card, instead of a stored history.
- **Hard limits everywhere:** 1 hour and 64 entries per card, and state unused for 30 days expires.

## 7. Bad input and bad rules

A broken payment goes to `transactions.dead` with the reason, and the stream carries on. A broken rule update is
ignored, and a rule version lower than the active one cannot roll it back.
