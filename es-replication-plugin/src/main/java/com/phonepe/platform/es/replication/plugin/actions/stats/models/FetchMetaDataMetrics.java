package com.phonepe.platform.es.replication.plugin.actions.stats.models;

import com.phonepe.platform.es.replication.plugin.actions.stats.StatsUtil;
import com.phonepe.platform.es.replication.plugin.metrics.FetchMetaDataActionMetrics;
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
public class FetchMetaDataMetrics implements ToXContentFragment, Writeable {

    private long lastFetchMetaDataTimeTaken;
    private long totalFetchMetaDataTimeTaken;
    private long fetchMetaDataCounter;
    private float fetchMetaDataAvgTimeTaken;

    public FetchMetaDataMetrics(StreamInput in) throws IOException {
        lastFetchMetaDataTimeTaken = in.readOptionalLong();
        totalFetchMetaDataTimeTaken = in.readOptionalLong();
        fetchMetaDataCounter = in.readOptionalLong();
        fetchMetaDataAvgTimeTaken = in.readOptionalFloat();
    }
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalLong(lastFetchMetaDataTimeTaken);
        out.writeOptionalLong(totalFetchMetaDataTimeTaken);
        out.writeOptionalLong(fetchMetaDataCounter);
        out.writeOptionalFloat(fetchMetaDataAvgTimeTaken);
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

    public static FetchMetaDataMetrics getFetchMetaDataMetrics(FetchMetaDataActionMetrics fetchMetaDataActionMetrics){
        return FetchMetaDataMetrics.builder()
                .fetchMetaDataCounter(StatsUtil.safeGetLong(fetchMetaDataActionMetrics.getFetchMetaDataCounter()))
                .totalFetchMetaDataTimeTaken(StatsUtil.safeGetLong(fetchMetaDataActionMetrics.getTotalFetchMetaDataTimeTaken()))
                .lastFetchMetaDataTimeTaken(StatsUtil.safeGetLong(fetchMetaDataActionMetrics.getLastFetchMetaDataTimeTaken()))
                .fetchMetaDataAvgTimeTaken(StatsUtil.safeGetFloat(fetchMetaDataActionMetrics.getFetchMetaDataAvgTimeTaken()))
                .build();
    }
}
