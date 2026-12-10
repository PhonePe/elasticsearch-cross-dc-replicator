package com.phonepe.platform.es.connector.sink;

import com.phonepe.platform.es.connector.sink.processors.translog.TranslogChangesHandler;
import com.phonepe.platform.es.replicator.models.changes.TranslogChanges;
import java.io.IOException;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Singleton
@RequiredArgsConstructor(onConstructor = @__(@Inject))
public class HousekeepingService {

    private final TranslogChangesHandler translogChangesHandler;

    public void replayTranslogChanges(TranslogChanges translogChanges) throws IOException {

        translogChangesHandler.process(translogChanges);
        log.info("Applied successfully: Index: {}, ShardId: {}",
            translogChanges.getIndexName(), translogChanges.getShardId());


    }
}
