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
import com.phonepe.platform.es.replication.plugin.metrics.FetchCheckPointActionMetrics;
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
public class FetchCheckPointMetrics implements ToXContentFragment, Writeable {

    private long lastFetchCheckPointsTimeTaken;
    private long totalFetchCheckPointsTimeTaken;
    private long fetchCheckPointsCounter;
    private float fetchCheckPointsAvgTimeTaken;

    public FetchCheckPointMetrics(StreamInput in) throws IOException {
        lastFetchCheckPointsTimeTaken = in.readOptionalLong();
        totalFetchCheckPointsTimeTaken = in.readOptionalLong();
        fetchCheckPointsCounter = in.readOptionalLong();
        fetchCheckPointsAvgTimeTaken = in.readOptionalFloat();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalLong(lastFetchCheckPointsTimeTaken);
        out.writeOptionalLong(totalFetchCheckPointsTimeTaken);
        out.writeOptionalLong(fetchCheckPointsCounter);
        out.writeOptionalFloat(fetchCheckPointsAvgTimeTaken);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("lastFetchCheckPointsTimeTaken", lastFetchCheckPointsTimeTaken);
        builder.field("totalFetchCheckPointsTimeTaken", totalFetchCheckPointsTimeTaken);
        builder.field("fetchCheckPointsCounter", fetchCheckPointsCounter);
        builder.field("fetchCheckPointsAvgTimeTaken", fetchCheckPointsAvgTimeTaken);
        builder.endObject();
        return builder;
    }

    public static FetchCheckPointMetrics getFetchPointMetrics(FetchCheckPointActionMetrics fetchCheckPointActionMetrics){
        return FetchCheckPointMetrics.builder()
                .lastFetchCheckPointsTimeTaken(StatsUtil.safeGetLong(fetchCheckPointActionMetrics.getLastFetchCheckPointsTime()))
                .fetchCheckPointsCounter(StatsUtil.safeGetLong(fetchCheckPointActionMetrics.getFetchCheckPointsCounter()))
                .fetchCheckPointsAvgTimeTaken(StatsUtil.safeGetFloat(fetchCheckPointActionMetrics.getFetchCheckPointsAvgTimeTaken()))
                .totalFetchCheckPointsTimeTaken(StatsUtil.safeGetLong(fetchCheckPointActionMetrics.getTotalFetchCheckPointsTimeTaken()))
                .build();
    }
}
