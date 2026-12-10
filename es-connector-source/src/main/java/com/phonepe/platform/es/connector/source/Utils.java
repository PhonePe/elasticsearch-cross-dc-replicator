package com.phonepe.platform.es.connector.source;

import com.phonepe.platform.es.replicator.models.EsIndexMetadata;
import java.util.List;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.client.ResponseException;

@UtilityClass
@Slf4j
public class Utils {

    public boolean matchesPattern(final EsIndexMetadata im,
                                  final List<String> patterns) {
        return patterns.stream()
                .anyMatch(pattern -> im.getIndexName()
                        .matches(pattern));
    }

    public boolean doesNotMatchesPattern(final EsIndexMetadata im,
                                         final List<String> patterns) {
        return !matchesPattern(im, patterns);
    }

    public boolean handleIndexDeletedException(final Throwable exception,
                                               final String jobId,
                                               final Runnable cancelAction) {
        if (exception instanceof ResponseException) {
            final ResponseException respException = (ResponseException) exception;
            if (respException.getMessage().contains("no such index") ||
                    respException.getResponse().getStatusLine().getStatusCode() == 404) {
                log.info("Cancelling task {} as index seems to have been deleted.", jobId);
                cancelAction.run();
                return true;
            }
        }
        return false;
    }
}
