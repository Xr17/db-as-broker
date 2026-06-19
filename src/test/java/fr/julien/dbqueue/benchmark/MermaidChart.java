package fr.julien.dbqueue.benchmark;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Helpers pour générer des blocs Mermaid {@code xychart-beta} embarqués dans
 * les rapports markdown. GitHub rend nativement ces blocs — utile pour les slides.
 *
 * <p>Limite connue : {@code xychart-beta} ne nomme pas les séries (pas de
 * légende automatique). On précise dans la légende textuelle qui est qui.
 */
public final class MermaidChart {

    private MermaidChart() {}

    /** Pratique pour deux séries de même axe X. */
    public static String compareLines(String title, String xLabel, int[] xValues,
                                       String yLabel, double yMax,
                                       String labelA, double[] seriesA,
                                       String labelB, double[] seriesB) {
        Map<String, double[]> series = new LinkedHashMap<>();
        series.put(labelA, seriesA);
        series.put(labelB, seriesB);
        return multiLine(title, xLabel, xValues, yLabel, yMax, series);
    }

    /** N séries sur le même graphique. Ordre = ordre des `line`. */
    public static String multiLine(String title, String xLabel, int[] xValues,
                                    String yLabel, double yMax,
                                    Map<String, double[]> series) {
        StringBuilder sb = new StringBuilder();
        sb.append("```mermaid\n");
        sb.append("xychart-beta\n");
        sb.append("    title \"").append(title).append("\"\n");
        sb.append("    x-axis \"").append(xLabel).append("\" ")
            .append(Arrays.toString(xValues)).append("\n");
        sb.append("    y-axis \"").append(yLabel).append("\" 0 --> ").append((long) yMax).append("\n");
        for (var entry : series.entrySet()) {
            sb.append("    line ").append(format(entry.getValue())).append("\n");
        }
        sb.append("```\n");
        // Légende texte sous le chart (Mermaid xychart-beta n'a pas de légende native).
        sb.append("<sub>");
        int idx = 0;
        for (String label : series.keySet()) {
            if (idx > 0) sb.append(" · ");
            sb.append(idx == 0 ? "🟦 " : (idx == 1 ? "🟧 " : "▫ "));
            sb.append(label);
            idx++;
        }
        sb.append("</sub>\n");
        return sb.toString();
    }

    public static String singleLine(String title, String xLabel, int[] xValues,
                                     String yLabel, double yMax, double[] series) {
        Map<String, double[]> m = new LinkedHashMap<>();
        m.put("", series);
        return multiLine(title, xLabel, xValues, yLabel, yMax, m);
    }

    private static String format(double[] values) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < values.length; i++) {
            if (i > 0) sb.append(", ");
            sb.append(String.format(java.util.Locale.US, "%.0f", values[i]));
        }
        sb.append("]");
        return sb.toString();
    }
}
