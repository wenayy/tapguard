package io.tapguard;

/** What is remembered about one earlier transaction of a card. */
public class Seen implements Comparable<Seen> {
    public long ts;
    public String txnId;
    public long amountMinor;
    public boolean present;
    public double lat;
    public double lon;

    public Seen() {}

    public Seen(Txn t, boolean present) {
        this.ts = t.eventTimeMs;
        this.txnId = t.txnId;
        this.amountMinor = t.amountMinor;
        this.present = present;
        this.lat = t.lat;
        this.lon = t.lon;
    }

    @Override
    public int compareTo(Seen o) {
        int c = Long.compare(ts, o.ts);
        return c != 0 ? c : txnId.compareTo(o.txnId);
    }
}
