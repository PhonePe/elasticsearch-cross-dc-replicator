package com.phonepe.platform.es.replication.plugin.actions.stats;

import com.phonepe.platform.es.replication.plugin.actions.stats.models.*;
import com.phonepe.platform.es.replication.plugin.metrics.PluginMetrics;
import lombok.*;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

@Data
@NoArgsConstructor
public class PluginStatsResponse extends ActionResponse implements ToXContentFragment, Writeable {

    private OpsMetrics opsMetrics;
    private FetchChangesMetrics fetchChangesMetrics;
    private ReplayChangesMetrics replayChangesMetrics;
    private FetchMetaDataMetrics fetchMetaDataMetrics;
    private FetchCheckPointMetrics fetchCheckPointMetrics;

    public PluginStatsResponse(StreamInput input) throws IOException {
        //TODO: check how it was working in first place ?
        fetchChangesMetrics = new FetchChangesMetrics(input);
        opsMetrics = new OpsMetrics(input);
        fetchCheckPointMetrics = new FetchCheckPointMetrics(input);
        fetchMetaDataMetrics = new FetchMetaDataMetrics(input);
        replayChangesMetrics = new ReplayChangesMetrics(input);
    }

    @Builder
    public PluginStatsResponse(FetchChangesMetrics fetchChangesMetrics,
                               FetchCheckPointMetrics fetchCheckPointMetrics,
                               FetchMetaDataMetrics fetchMetaDataMetrics,
                               ReplayChangesMetrics replayChangesMetrics,
                               OpsMetrics opsMetrics) {
        this.fetchChangesMetrics = fetchChangesMetrics;
        this.fetchCheckPointMetrics = fetchCheckPointMetrics;
        this.fetchMetaDataMetrics = fetchMetaDataMetrics;
        this.replayChangesMetrics = replayChangesMetrics;
        this.opsMetrics = opsMetrics;

    }

    public PluginStatsResponse(PluginMetrics pluginMetrics){
            this(FetchChangesMetrics.getFetchChangesMetrics(pluginMetrics.getFetchChangesActionMetrics()),
                FetchCheckPointMetrics.getFetchPointMetrics(pluginMetrics.getFetchCheckPointActionMetrics()),
                FetchMetaDataMetrics.getFetchMetaDataMetrics(pluginMetrics.getFetchMetaDataActionMetrics()),
                ReplayChangesMetrics.getReplayChangesMetrics(pluginMetrics.getReplayChangesActionMetrics()),
                OpsMetrics.getOpsMetrics(pluginMetrics.getPluginOpsMetrics()));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        fetchChangesMetrics.writeTo(out);
        opsMetrics.writeTo(out);
        fetchCheckPointMetrics.writeTo(out);
        fetchMetaDataMetrics.writeTo(out);
        replayChangesMetrics.writeTo(out);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("fetchChangesMetrics", fetchChangesMetrics);
        builder.field("opsMetrics", opsMetrics);
        builder.field("fetchCheckPointRequest", fetchCheckPointMetrics);
        builder.field("fetchMetaDataRequest", fetchMetaDataMetrics);
        builder.field("replayChangesRequest", replayChangesMetrics);
        builder.endObject();
        return builder;
    }
}
