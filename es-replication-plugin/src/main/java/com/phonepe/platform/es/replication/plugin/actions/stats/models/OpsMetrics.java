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
import com.phonepe.platform.es.replication.plugin.metrics.PluginOpsMetrics;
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
public class OpsMetrics implements ToXContentFragment, Writeable {
    private long opsWritten;
    private long opsWriteFailure;
    private long opsRead;
    private long opsReadFailures;
    private long totalWriteTime;
    private long lastWriteOpsTime;
    private long lastReadOpsTime;

    public OpsMetrics(StreamInput in) throws IOException {
        opsRead = in.readOptionalLong();
        opsWritten = in.readOptionalLong();
        opsWriteFailure = in.readOptionalLong();
        opsReadFailures = in.readOptionalLong();
        lastWriteOpsTime = in.readOptionalLong();
        totalWriteTime = in.readOptionalLong();
        lastReadOpsTime = in.readOptionalLong();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalLong(opsRead);
        out.writeOptionalLong(opsWritten);
        out.writeOptionalLong(opsWriteFailure);
        out.writeOptionalLong(opsReadFailures);
        out.writeOptionalLong(lastWriteOpsTime);
        out.writeOptionalLong(totalWriteTime);
        out.writeOptionalLong(lastReadOpsTime);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("opsRead", opsRead);
        builder.field("opsWritten", opsWritten);
        builder.field("opsWrittenFailure", opsWriteFailure);
        builder.field("opsReadFailure", opsReadFailures);
        builder.field("lastWriteOpsTime", lastWriteOpsTime);
        builder.field("totalWriteTime", totalWriteTime);
        builder.field("lastReadOpsTime", lastReadOpsTime);
        builder.endObject();
        return builder;
    }

    public static OpsMetrics getOpsMetrics(PluginOpsMetrics pluginOpsMetrics){
        return OpsMetrics.builder()
                .opsRead(StatsUtil.safeGetLong(pluginOpsMetrics.getOpsRead()))
                .opsWritten(StatsUtil.safeGetLong(pluginOpsMetrics.getOpsWritten()))
                .totalWriteTime(StatsUtil.safeGetLong(pluginOpsMetrics.getTotalWriteTime()))
                .lastReadOpsTime(StatsUtil.safeGetLong(pluginOpsMetrics.getLastReadOpsTime()))
                .lastWriteOpsTime(StatsUtil.safeGetLong(pluginOpsMetrics.getLastWriteOpsTime()))
                .opsReadFailures(StatsUtil.safeGetLong(pluginOpsMetrics.getOpsReadFailures()))
                .opsWriteFailure(StatsUtil.safeGetLong(pluginOpsMetrics.getOpsWriteFailure()))
                .build();
    }
}
