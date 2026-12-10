package com.phonepe.plaftorm.es.replicator.commons.job;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@UtilityClass
public class JobUtils {
    public static <T> boolean executeSingleJob(
            JobContext<T> context, final JobResponseCombiner<T> responseCombiner, final Job<T> job) {
        log.debug("Calling: {}", job.jobId());
        try {
            if (context.isStopped()) {
                log.warn("Job {} has already been stopped", job.jobId());
            } else {
                responseCombiner.combine(job, job.execute(context, responseCombiner));
                log.debug("Job {} completed successfully", job.jobId());
                return true;
            }
        }
        catch (Exception e) {
            if (responseCombiner.handleError(e)) {
                log.error("Job {} failed with error: {}", job.jobId(), e.getMessage(), e);
            } else {
                log.error("Job {} failed with error {} Subsequent executions to be skipped", job.jobId(),
                        e.getMessage(), e);
            }
            context.markStopped();
        }
        return false;
    }

    public static<T> String idFromChildren(List<Job<T>> jobs) {
        return UUID.nameUUIDFromBytes(
                        jobs.stream().map(Job::jobId).collect(Collectors.joining()).getBytes(StandardCharsets.UTF_8))
                .toString();
    }
}
