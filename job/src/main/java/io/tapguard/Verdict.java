package io.tapguard;

import java.util.List;

/** The outcome for one transaction. */
public record Verdict(Kind kind, int score, String decision, List<String> reasons) {
    public enum Kind { OK, ALERT, LATE, DUPLICATE }

    static final Verdict DUPLICATE = new Verdict(Kind.DUPLICATE, 0, "APPROVE", List.of());
    static final Verdict LATE = new Verdict(Kind.LATE, 0, "APPROVE", List.of());
}
