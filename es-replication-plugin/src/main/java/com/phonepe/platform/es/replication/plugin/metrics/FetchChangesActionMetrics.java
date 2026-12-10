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
public class FetchChangesActionMetrics implements Writeable, ToXContentObject {

    private AtomicLong lastChangesFetchTime;
    private AtomicReference<Float> changesFetchAvgTime;
    private AtomicLong changesFetchCounter;
    private AtomicLong changesFetchTotalTime;

    public FetchChangesActionMetrics(){
        lastChangesFetchTime = new AtomicLong(0);
        changesFetchCounter = new AtomicLong(0);
        changesFetchTotalTime = new AtomicLong(0);
        changesFetchAvgTime = new AtomicReference<>(0.0F);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {

        out.writeLong(lastChangesFetchTime.get());
        out.writeFloat(changesFetchAvgTime.get());
        out.writeLong(changesFetchCounter.get());
        out.writeLong(changesFetchTotalTime.get());

    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("lastChangesFetchTime", lastChangesFetchTime);
        builder.field("changesFetchAvgTime", changesFetchAvgTime);
        builder.field("changesFetchCounter", changesFetchCounter);
        builder.field("changesFetchTotalTime", changesFetchTotalTime);
        builder.endObject();
        return builder;
    }
}
