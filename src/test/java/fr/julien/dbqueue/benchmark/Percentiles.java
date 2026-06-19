package fr.julien.dbqueue.benchmark;

import java.util.Arrays;

/**
 * Calcul de percentiles sur un tableau de mesures en nanos.
 * Volontairement simpliste — pas d'HDR ni de streaming. Pour la taille de nos
 * échantillons (10k–100k), ça suffit largement.
 */
public final class Percentiles {

    private Percentiles() {}

    public static long[] computeMs(long[] nanos, double... ps) {
        long[] sorted = Arrays.copyOf(nanos, nanos.length);
        Arrays.sort(sorted);
        long[] result = new long[ps.length];
        for (int i = 0; i < ps.length; i++) {
            int idx = (int) Math.min(sorted.length - 1L, Math.max(0L, Math.round(ps[i] * (sorted.length - 1))));
            result[i] = sorted[idx] / 1_000_000;
        }
        return result;
    }
}
