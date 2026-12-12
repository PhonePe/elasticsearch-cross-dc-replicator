/*
 *  Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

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
