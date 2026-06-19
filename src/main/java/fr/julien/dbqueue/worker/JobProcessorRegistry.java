package fr.julien.dbqueue.worker;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class JobProcessorRegistry {

    private final Map<String, JobProcessor> byType;

    public JobProcessorRegistry(List<JobProcessor> processors) {
        this.byType = processors.stream()
            .collect(Collectors.toUnmodifiableMap(JobProcessor::type, Function.identity()));
    }

    public JobProcessor get(String type) {
        JobProcessor p = byType.get(type);
        if (p == null) {
            throw new IllegalStateException("No processor registered for type: " + type);
        }
        return p;
    }
}
