package com.phonepe.platform.es.replication.plugin.actions.stats.models;

import com.phonepe.platform.es.replication.plugin.actions.stats.StatsUtil;
import com.phonepe.platform.es.replication.plugin.metrics.ReplayChangesActionMetrics;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReplayChangesMetrics implements ToXContentFragment, Writeable {
    private long lastChangesReplayedAt;
    private long lastChangesReplayingTimeTaken;
    private float replayingAvgTimeTaken;
    private long totalTimeTakenToReplay;
    private long changesReplayCounter;

    public ReplayChangesMetrics(StreamInput in) throws IOException {
        lastChangesReplayedAt = in.readOptionalLong();
        lastChangesReplayingTimeTaken = in.readOptionalLong();
        totalTimeTakenToReplay = in.readOptionalLong();
        changesReplayCounter = in.readOptionalLong();
        replayingAvgTimeTaken = in.readOptionalFloat();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalLong(lastChangesReplayedAt);
        out.writeOptionalLong(lastChangesReplayingTimeTaken);
        out.writeOptionalLong(totalTimeTakenToReplay);
        out.writeOptionalLong(changesReplayCounter);
        out.writeOptionalFloat(replayingAvgTimeTaken);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("lastChangesReplayedAt", lastChangesReplayedAt);
        builder.field("lastChangesReplayingTimeTaken", lastChangesReplayingTimeTaken);
        builder.field("totalTimeTakenToReplay", totalTimeTakenToReplay);
        builder.field("changesReplayCounter", changesReplayCounter);
        builder.field("replayingAvgTimeTaken", replayingAvgTimeTaken);
        builder.endObject();
        return builder;
    }

    public static ReplayChangesMetrics getReplayChangesMetrics(ReplayChangesActionMetrics replayChangesActionMetrics){
        return ReplayChangesMetrics.builder()
                .lastChangesReplayedAt(StatsUtil.safeGetLong(replayChangesActionMetrics.getLastChangesReplayedAt()))
                .lastChangesReplayingTimeTaken(StatsUtil.safeGetLong(replayChangesActionMetrics.getLastChangesReplayingTimeTaken()))
                .replayingAvgTimeTaken(StatsUtil.safeGetFloat(replayChangesActionMetrics.getReplayingAvgTimeTaken()) )
                .totalTimeTakenToReplay(StatsUtil.safeGetLong(replayChangesActionMetrics.getTotalTimeTakenToReplay()))
                .changesReplayCounter(StatsUtil.safeGetLong(replayChangesActionMetrics.getChangesReplayCounter()))
                .build();
    }
}
