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

package com.phonepe.platform.es.replication.plugin.metrics;

import lombok.Data;
import org.elasticsearch.common.inject.Singleton;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;

@Data
@Singleton
public class PluginOpsMetrics implements Writeable, ToXContentObject {
    private AtomicLong opsWritten;
    private AtomicLong opsWriteFailure;
    private AtomicLong opsRead;
    private AtomicLong opsReadFailures;
    private AtomicLong totalWriteTime;
    private AtomicLong lastWriteOpsTime;
    private AtomicLong lastReadOpsTime;

    public PluginOpsMetrics(){
        opsRead = new AtomicLong(0);
        opsWritten = new AtomicLong(0);
        opsReadFailures = new AtomicLong(0);
        opsWriteFailure = new AtomicLong(0);
        totalWriteTime = new AtomicLong(0);
        lastReadOpsTime = new AtomicLong(0);
        lastWriteOpsTime = new AtomicLong(0);
    }
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeLong(opsRead.get());
        out.writeLong(opsWritten.get());
        out.writeLong(opsWriteFailure.get());
        out.writeLong(opsReadFailures.get());
        out.writeLong(lastWriteOpsTime.get());
        out.writeLong(totalWriteTime.get());
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("opsWritten", opsWritten);
        builder.field("opsWrittenFailure", opsWriteFailure);
        builder.field("opsRead", opsRead);
        builder.field("opsReadFailure", opsReadFailures);
        builder.field("totalWriteTime", totalWriteTime);
        builder.field("lastReadOpsTime", lastReadOpsTime);
        builder.field("lastWriteOpsTime", lastWriteOpsTime);
        builder.endObject();
        return builder;
    }
}
