package com.phonepe.platform.es.replication.plugin.metrics;

import lombok.Data;
import org.elasticsearch.common.inject.Singleton;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Data
@Singleton
public class ReplayChangesActionMetrics implements Writeable, ToXContentObject {

    private AtomicLong lastChangesReplayedAt;
    private AtomicLong lastChangesReplayingTimeTaken;
    private AtomicReference<Float> replayingAvgTimeTaken;
    private AtomicLong totalTimeTakenToReplay;
    private AtomicLong changesReplayCounter;

    public ReplayChangesActionMetrics(){
        this.lastChangesReplayedAt = new AtomicLong(0);
        this.lastChangesReplayingTimeTaken = new AtomicLong(0);
        this.replayingAvgTimeTaken = new AtomicReference<>(0.0F);
        this.totalTimeTakenToReplay = new AtomicLong(0);
        this.changesReplayCounter = new AtomicLong(0);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeLong(lastChangesReplayedAt.get());
        out.writeLong(lastChangesReplayingTimeTaken.get());
        out.writeLong(totalTimeTakenToReplay.get());
        out.writeLong(changesReplayCounter.get());
        out.writeFloat(replayingAvgTimeTaken.get());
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
}
