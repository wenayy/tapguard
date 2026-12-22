package io.tapguard;

import java.util.Iterator;
import java.util.Map;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** Thresholds. They travel through a broadcast stream, so they can change while the job runs. */
public class Rules {
    private static final ObjectMapper JSON = new ObjectMapper();

    public int version = 1;
    /** How much of a card's recent past is kept. */
    public long historyMs = 60 * 60_000L;
    /** Hard cap, so one hot card cannot grow its state forever. */
    public int maxHistory = 64;
    /** An event this far behind the card's newest one is late. */
    public long lateMs = 5 * 60_000L;
    public long velocityWindowMs = 60_000;
    public int velocityCount = 5;
    public int velocityPoints = 60;
    public double geoMaxKmh = 900;
    public double geoMinKm = 100;
    public int geoPoints = 80;
    public long probeWindowMs = 10 * 60_000L;
    public long probeMaxMinor = 5_000;
    public int probeCount = 3;
    public long probeCashoutMinor = 200_000;
    public int probePoints = 90;
    public int amountMinSamples = 15;
    public double amountSigmas = 4.5;
    public int amountPoints = 40;
    public int reviewAt = 40;
    public int blockAt = 80;

    /**
     * Reads a rule update such as {"version": 2, "velocityCount": 4}. Fields that are left out keep
     * their defaults. Returns null for anything invalid: a typo in a rule must not stop the job.
     */
    public static Rules parse(String raw) {
        try {
            JsonNode update = JSON.readTree(raw);
            ObjectNode merged = JSON.valueToTree(new Rules());
            if (update == null || !update.isObject() || !update.path("version").isInt()) {
                return null;
            }
            for (Iterator<Map.Entry<String, JsonNode>> it = update.fields(); it.hasNext(); ) {
                Map.Entry<String, JsonNode> f = it.next();
                if (!merged.has(f.getKey()) || !f.getValue().isNumber() || f.getValue().asDouble() <= 0) {
                    return null;
                }
                merged.set(f.getKey(), f.getValue());
            }
            return JSON.treeToValue(merged, Rules.class);
        } catch (Exception e) {
            return null;
        }
    }
}
