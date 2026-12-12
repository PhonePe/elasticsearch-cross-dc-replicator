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
import com.phonepe.platform.es.replication.plugin.metrics.FetchChangesActionMetrics;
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
public class FetchChangesMetrics implements ToXContentFragment, Writeable {

    private long lastChangesFetchTime;
    private float changesFetchAvgTime;
    private long changesFetchCounter;
    private long changesFetchTotalTime;

    public FetchChangesMetrics(StreamInput in) throws IOException {
        lastChangesFetchTime = in.readOptionalLong();
        changesFetchAvgTime = in.readOptionalFloat();
        changesFetchCounter = in.readOptionalLong();
        changesFetchTotalTime = in.readOptionalLong();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalLong(lastChangesFetchTime);
        out.writeOptionalFloat(changesFetchAvgTime);
        out.writeOptionalLong(changesFetchCounter);
        out.writeOptionalLong(changesFetchTotalTime);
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

    public static FetchChangesMetrics getFetchChangesMetrics(FetchChangesActionMetrics fetchChangesActionMetrics){
        return FetchChangesMetrics.builder()
                .changesFetchAvgTime(StatsUtil.safeGetFloat(fetchChangesActionMetrics.getChangesFetchAvgTime()))
                .lastChangesFetchTime(StatsUtil.safeGetLong(fetchChangesActionMetrics.getLastChangesFetchTime()))
                .changesFetchTotalTime(StatsUtil.safeGetLong(fetchChangesActionMetrics.getChangesFetchTotalTime()))
                .changesFetchCounter(StatsUtil.safeGetLong(fetchChangesActionMetrics.getChangesFetchCounter()))
                .build();
    }
}
