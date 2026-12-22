package io.tapguard;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * The fraud rules. Pure logic with no Flink types, mirrored by rules/tapguard/rules.py.
 *
 * <p>{@code recent} is sorted by event time and is updated in place, as is {@code stats}.
 */
public final class Scorer {
    private Scorer() {}

    public static Verdict score(List<Seen> recent, SpendStats stats, Txn t, Rules r) {
        final long ts = t.eventTimeMs;
        for (Seen s : recent) {
            if (s.txnId.equals(t.txnId)) {
                return Verdict.DUPLICATE;
            }
        }
        if (!recent.isEmpty() && ts < recent.get(recent.size() - 1).ts - r.lateMs) {
            return Verdict.LATE;
        }

        int inWindow = 1;
        int probes = 0;
        Seen lastPresent = null;
        for (Seen s : recent) {
            if (s.ts > ts) {
                break;
            }
            if (s.ts > ts - r.velocityWindowMs) {
                inWindow++;
            }
            if (s.ts > ts - r.probeWindowMs && s.amountMinor <= r.probeMaxMinor) {
                probes++;
            }
            if (s.present) {
                lastPresent = s;
            }
        }

        int points = 0;
        List<String> reasons = new ArrayList<>(2);
        if (inWindow >= r.velocityCount) {
            points += r.velocityPoints;
            reasons.add("velocity:" + inWindow + "_in_" + r.velocityWindowMs / 1000 + "s");
        }
        if (t.cardPresent() && lastPresent != null) {
            double km = haversineKm(lastPresent.lat, lastPresent.lon, t.lat, t.lon);
            double hours = Math.max(ts - lastPresent.ts, 1000) / 3_600_000.0;
            if (km >= r.geoMinKm && km / hours > r.geoMaxKmh) {
                points += r.geoPoints;
                reasons.add(String.format(Locale.ROOT, "impossible_travel:%.0fkm_in_%.0fmin", km, hours * 60));
            }
        }
        if (t.amountMinor >= r.probeCashoutMinor && probes >= r.probeCount) {
            points += r.probePoints;
            reasons.add("card_testing:" + probes + "_probes");
        }
        double x = Math.log(t.amountMinor);
        if (stats.n >= r.amountMinSamples) {
            double z = stats.sigmas(x);
            if (z > r.amountSigmas) {
                points += r.amountPoints;
                reasons.add(String.format(Locale.ROOT, "unusual_amount:%.1f_sigma", z));
            }
        }

        points = Math.min(points, 100);
        String decision = points >= r.blockAt ? "BLOCK" : points >= r.reviewAt ? "REVIEW" : "APPROVE";
        if (decision.equals("APPROVE")) { // a fraudster must not be able to teach us a new normal
            stats.add(x);
        }
        // A blocked payment did not happen, so it must not move the card on the map.
        remember(recent, new Seen(t, t.cardPresent() && !decision.equals("BLOCK")), r);
        return new Verdict(
                decision.equals("APPROVE") ? Verdict.Kind.OK : Verdict.Kind.ALERT, points, decision, reasons);
    }

    private static void remember(List<Seen> recent, Seen now, Rules r) {
        recent.removeIf(s -> s.ts <= now.ts - r.historyMs);
        int i = recent.size();
        while (i > 0 && recent.get(i - 1).compareTo(now) > 0) {
            i--;
        }
        recent.add(i, now);
        while (recent.size() > r.maxHistory) {
            recent.remove(0);
        }
    }

    static double haversineKm(double lat1, double lon1, double lat2, double lon2) {
        double p1 = Math.toRadians(lat1);
        double p2 = Math.toRadians(lat2);
        double a = Math.pow(Math.sin((p2 - p1) / 2), 2)
                + Math.cos(p1) * Math.cos(p2) * Math.pow(Math.sin(Math.toRadians(lon2 - lon1) / 2), 2);
        return 2 * 6371.0 * Math.asin(Math.sqrt(a));
    }
}
