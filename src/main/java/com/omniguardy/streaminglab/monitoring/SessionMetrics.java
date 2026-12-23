package com.omniguardy.streaminglab.monitoring;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

@Component
public class SessionMetrics {

    public enum Group {
        NORMAL, DELAYED;

        public String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    private final MeterRegistry meters;

    public SessionMetrics(MeterRegistry meters) {
        this.meters = meters;
    }

    public void terminal(Group group, boolean complete, long duration, long closingDelay) {
        String outcome = complete ? "complete" : "incomplete";
        meters.counter("lab.session.terminal", "group", group.label(), "outcome", outcome).increment();
        record("lab.session.duration", group, outcome, duration);
        record("lab.session.closing.delay", group, outcome, closingDelay);
    }

    public void analysis(Group group, boolean complete, long afterCaptureReport) {
        record("lab.session.capture.to.analysis", group, complete ? "complete" : "incomplete", afterCaptureReport);
    }

    public void frame(Group group, boolean success, long duration) {
        String outcome = success ? "success" : "failure";
        meters.counter("lab.frame.terminal", "group", group.label(), "outcome", outcome).increment();
        record("lab.frame.end.to.end", group, outcome, duration);
    }

    private void record(String name, Group group, String outcome, long nanos) {
        meters.timer(name, "group", group.label(), "outcome", outcome).record(nanos, TimeUnit.NANOSECONDS);
    }
}
