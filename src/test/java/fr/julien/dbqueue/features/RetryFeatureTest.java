package fr.julien.dbqueue.features;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetryFeatureTest {

    @Test
    void backoffFormula_matchesSpec() {
        long base = 1000;
        assertThat(RetryFeature.backoffMillis(1, base)).isEqualTo(2000);
        assertThat(RetryFeature.backoffMillis(2, base)).isEqualTo(4000);
        assertThat(RetryFeature.backoffMillis(3, base)).isEqualTo(8000);
        assertThat(RetryFeature.backoffMillis(4, base)).isEqualTo(16000);
        assertThat(RetryFeature.backoffMillis(5, base)).isEqualTo(32000);
    }

    @Test
    void backoffFormula_rejectsZeroAttempts() {
        assertThatThrownBy(() -> RetryFeature.backoffMillis(0, 1000))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
