package io.tapguard;

/** Welford running mean and variance over log(amount): constant memory, no stored history. */
public class SpendStats {
    public long n;
    public double mean;
    public double m2;

    public void add(double x) {
        n++;
        double delta = x - mean;
        mean += delta / n;
        m2 += delta * (x - mean);
    }

    public double sigmas(double x) {
        return (x - mean) / Math.max(Math.sqrt(m2 / (n - 1)), 0.1);
    }
}
