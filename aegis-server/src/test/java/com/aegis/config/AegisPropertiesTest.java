package com.aegis.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class AegisPropertiesTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestConfig.class);

    @EnableConfigurationProperties(AegisProperties.class)
    static class TestConfig {
    }

    @Test
    @DisplayName("Should bind AegisProperties with explicit property values")
    void shouldBindAegisProperties() {
        contextRunner
                .withPropertyValues(
                        "aegis.scheduler.interval=7000",
                        "aegis.monitor.interval=15000",
                        "aegis.monitor.worker-offline-threshold=45000"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AegisProperties.class);

                    AegisProperties properties = context.getBean(AegisProperties.class);
                    assertThat(properties.scheduler()).isNotNull();
                    assertThat(properties.scheduler().interval()).isEqualTo(7000L);

                    assertThat(properties.monitor()).isNotNull();
                    assertThat(properties.monitor().interval()).isEqualTo(15000L);
                    assertThat(properties.monitor().workerOfflineThreshold()).isEqualTo(45000L);
                });
    }

    @Test
    @DisplayName("Should bind kebab-case and relaxed property names correctly")
    void shouldBindRelaxedPropertyNames() {
        contextRunner
                .withPropertyValues(
                        "aegis.scheduler.interval=3000",
                        "aegis.monitor.interval=8000",
                        "aegis.monitor.worker-offline-threshold=90000"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AegisProperties properties = context.getBean(AegisProperties.class);
                    assertThat(properties.scheduler().interval()).isEqualTo(3000L);
                    assertThat(properties.monitor().interval()).isEqualTo(8000L);
                    assertThat(properties.monitor().workerOfflineThreshold()).isEqualTo(90000L);
                });
    }

    @Test
    @DisplayName("Should bind camelCase and dot-separated properties correctly")
    void shouldBindDotSeparatedProperties() {
        contextRunner
                .withPropertyValues(
                        "aegis.scheduler.interval=12000",
                        "aegis.monitor.interval=20000",
                        "aegis.monitor.workerOfflineThreshold=80000"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AegisProperties properties = context.getBean(AegisProperties.class);
                    assertThat(properties.scheduler().interval()).isEqualTo(12000L);
                    assertThat(properties.monitor().interval()).isEqualTo(20000L);
                    assertThat(properties.monitor().workerOfflineThreshold()).isEqualTo(80000L);
                });
    }

    @Test
    @DisplayName("Should fail validation when properties are negative or non-positive")
    void shouldFailValidationOnInvalidValues() {
        contextRunner
                .withPropertyValues(
                        "aegis.scheduler.interval=-100",
                        "aegis.monitor.interval=1000",
                        "aegis.monitor.worker-offline-threshold=5000"
                )
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(org.springframework.boot.context.properties.bind.validation.BindValidationException.class);
                });
    }
}
