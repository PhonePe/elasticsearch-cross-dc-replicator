package com.phonepe.platform.es.connector.sink.processors.translog;

import com.google.inject.Inject;
import com.phonepe.plaftorm.es.replicator.commons.interfaces.Lifecycle;
import com.phonepe.platform.es.connector.sink.SinkConnectorConfig;
import com.phonepe.platform.es.replicator.models.exceptions.ReplicatorError;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Slf4j
public class TranslogChangesStreamProcessorManager implements Lifecycle {
    private final SinkConnectorConfig sinkConnectorConfig;

    private final ExecutorService executorService;

    private List<TranslogChangesStreamProcessor> processors;

    private final TranslogChangesStreamProcessorFactory translogChangesStreamProcessorFactory;

    @Inject
    public TranslogChangesStreamProcessorManager(final SinkConnectorConfig sinkConnectorConfig,
                                                 final TranslogChangesStreamProcessorFactory streamProcessorFactory) {
        this.sinkConnectorConfig = sinkConnectorConfig;
        this.translogChangesStreamProcessorFactory = streamProcessorFactory;
        this.executorService = Executors.newFixedThreadPool(sinkConnectorConfig.getNoOfTranslogStreamProcessors(),
                r -> new Thread(r, TranslogChangesStreamProcessor.class.getSimpleName()));
    }

    @Override
    public void start() throws Exception {
        if (processors == null || processors.isEmpty()) {
            log.info("Creating {} translog stream processors", sinkConnectorConfig.getNoOfTranslogStreamProcessors());
            processors = IntStream.range(0, sinkConnectorConfig.getNoOfTranslogStreamProcessors())
                    .mapToObj(i -> translogChangesStreamProcessorFactory.create("instance-" + i))
                    .collect(Collectors.toList());
        }

        processors.forEach(this::startProcessor);
    }

    private void startProcessor(final TranslogChangesStreamProcessor processor) {
        executorService.submit(() -> {
            try {
                processor.start();
            } catch (Exception e) {
                throw ReplicatorError.propagate(e);
            }
        });
    }

    @Override
    public void stop() throws Exception {
        processors.forEach(processor -> {
            try {
                processor.stop();
            } catch (Exception e) {
                throw ReplicatorError.propagate(e);
            }
        });

        boolean terminated = executorService.awaitTermination(10, TimeUnit.SECONDS);
        log.info("{} executor pool terminated successfull: {}", this.getClass().getSimpleName(), terminated);
    }
}
