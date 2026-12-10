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
public class FetchMetaDataActionMetrics implements Writeable, ToXContentObject {

    private AtomicLong lastFetchMetaDataTimeTaken;
    private AtomicLong lastMetaFetchedAt;
    private AtomicReference<Float> fetchMetaDataAvgTimeTaken;
    private AtomicLong totalFetchMetaDataTimeTaken;
    private AtomicLong fetchMetaDataCounter;

    public FetchMetaDataActionMetrics(){
        this.lastFetchMetaDataTimeTaken = new AtomicLong(0);
        this.lastMetaFetchedAt = new AtomicLong(0);
        this.fetchMetaDataAvgTimeTaken = new AtomicReference<>(0.0F);
        this.totalFetchMetaDataTimeTaken = new AtomicLong(0);
        this.fetchMetaDataCounter = new AtomicLong(0);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeLong(lastFetchMetaDataTimeTaken.get());
        out.writeLong(totalFetchMetaDataTimeTaken.get());
        out.writeLong(fetchMetaDataCounter.get());
        out.writeFloat(fetchMetaDataAvgTimeTaken.get());
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("lastFetchMetaDataTimeTaken", lastFetchMetaDataTimeTaken);
        builder.field("totalFetchMetaDataTimeTaken", totalFetchMetaDataTimeTaken);
        builder.field("fetchMetaDataCounter", fetchMetaDataCounter);
        builder.field("fetchMetaDataAvgTimeTaken", fetchMetaDataAvgTimeTaken);
        builder.endObject();
        return builder;
    }
}
