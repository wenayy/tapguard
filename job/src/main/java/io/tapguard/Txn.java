package io.tapguard;

/** One valid card authorisation. A public no-arg class so Flink uses its fast POJO serializer. */
public class Txn {
    public String txnId;
    public String cardToken;
    public String merchantId;
    public long amountMinor;
    public String channel;
    public double lat;
    public double lon;
    public long eventTimeMs;

    public boolean cardPresent() {
        return !"ECOM".equals(channel);
    }
}
