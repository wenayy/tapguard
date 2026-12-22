package io.tapguard;

import java.util.Set;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/** The result of reading one raw record: a transaction, or the reason it was rejected. */
public final class Parsed {
    static final int SCHEMA_VERSION = 1;
    private static final Set<String> CHANNELS = Set.of("POS", "ATM", "ECOM");
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    public final Txn txn;
    public final String reason;

    private Parsed(Txn txn, String reason) {
        this.txn = txn;
        this.reason = reason;
    }

    private static Parsed reject(String reason) {
        return new Parsed(null, reason);
    }

    public static Parsed of(String raw) {
        JsonNode d;
        try {
            d = JSON.readTree(raw);
        } catch (JsonProcessingException e) {
            return reject("invalid_json");
        }
        if (d == null || d.isMissingNode()) {
            return reject("invalid_json");
        }
        if (!d.isObject()) {
            return reject("not_an_object");
        }
        JsonNode version = d.get("schema_version");
        if (version == null || !version.isIntegralNumber() || version.asLong() != SCHEMA_VERSION) {
            return reject("unknown_schema_version");
        }
        for (String f : new String[] {
            "txn_id", "card_token", "merchant_id", "amount_minor", "channel", "lat", "lon", "event_time_ms"
        }) {
            if (!d.has(f)) {
                return reject("missing_field:" + f);
            }
        }
        if (!d.get("txn_id").isTextual() || !d.get("card_token").isTextual() || !d.get("merchant_id").isTextual()
                || !d.get("lat").isNumber() || !d.get("lon").isNumber()
                || !d.get("amount_minor").isIntegralNumber() || !d.get("amount_minor").canConvertToLong()
                || !d.get("event_time_ms").isIntegralNumber() || !d.get("event_time_ms").canConvertToLong()) {
            return reject("bad_type");
        }
        Txn t = new Txn();
        t.txnId = d.get("txn_id").asText();
        t.cardToken = d.get("card_token").asText();
        t.merchantId = d.get("merchant_id").asText();
        t.amountMinor = d.get("amount_minor").asLong();
        t.channel = d.get("channel").asText();
        t.lat = d.get("lat").asDouble();
        t.lon = d.get("lon").asDouble();
        t.eventTimeMs = d.get("event_time_ms").asLong();
        if (t.amountMinor <= 0) {
            return reject("non_positive_amount");
        }
        if (!CHANNELS.contains(t.channel)) {
            return reject("unknown_channel");
        }
        if (Math.abs(t.lat) > 90 || Math.abs(t.lon) > 180) {
            return reject("bad_coordinates");
        }
        return new Parsed(t, null);
    }
}
