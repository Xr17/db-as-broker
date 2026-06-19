package fr.julien.dbqueue.benchmark;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Résultat d'un bench : le markdown lisible humain + une représentation
 * structurée (Map sérialisable JSON) des mêmes données.
 *
 * <p>Le {@code data} est convention typique d'un rapport :
 * <pre>{@code
 * {
 *   "name": "Throughput by workers",
 *   "params": { ... },
 *   "series": [ { "workers": 1, "throughput_msg_s": 7.1, ... }, ... ]
 * }
 * }</pre>
 * Pour Bench 8 (matrice workers × durée), {@code series} est remplacé par
 * {@code matrix}. La forme exacte est laissée libre à chaque bench mais doit
 * rester sérialisable en JSON (types primitifs, String, List, Map).
 *
 * <p>Fabrique pratique pour les cas simples :
 * <pre>{@code
 * BenchResult.of(markdown,
 *     "name", "Throughput by workers",
 *     "params", Map.of("workers", 100, ...),
 *     "series", List.of(...));
 * }</pre>
 */
public record BenchResult(String markdown, Map<String, Object> data) {

    /** Constructeur pratique : passe des paires clé/valeur, retourne un BenchResult. */
    public static BenchResult of(String markdown, Object... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("keyValues doit contenir un nombre pair d'éléments");
        }
        Map<String, Object> data = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            data.put((String) keyValues[i], keyValues[i + 1]);
        }
        return new BenchResult(markdown, data);
    }

    /** Pour les benchs qui n'ont pas (encore) de data structurée : un fallback markdown-seul. */
    public static BenchResult markdownOnly(String markdown) {
        return new BenchResult(markdown, Map.of());
    }
}
