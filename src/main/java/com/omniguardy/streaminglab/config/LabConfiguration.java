package com.omniguardy.streaminglab.config;

import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.frame.processing.async.AsyncFrameProcessor;
import com.omniguardy.streaminglab.frame.processing.sync.SynchronousFrameProcessor;
import com.omniguardy.streaminglab.vision.client.VisionClient;
import com.omniguardy.streaminglab.session.repository.InMemorySessionRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.time.Clock;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties({LabProperties.class, ProcessingProperties.class})
public class LabConfiguration {

    @Bean
    FrameProcessor frameProcessor(LabProperties lab, ProcessingProperties settings, VisionClient vision,
                                  MeterRegistry meters, InMemorySessionRepository sessions) throws IOException {
        var strategy = ProcessingProperties.Strategy.parse(lab.strategy());
        meters.gauge("lab.strategy.info", java.util.List.of(io.micrometer.core.instrument.Tag.of("strategy", strategy.name())),
                strategy, ignored -> 1);
        var sync = new SynchronousFrameProcessor(vision, meters);
        if (strategy == ProcessingProperties.Strategy.SYNC) {
            return sync;
        }
        return new AsyncFrameProcessor(strategy, settings, lab.vision().maxConcurrent(), sync, meters, () -> sessions.activeCount() > 0);
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
