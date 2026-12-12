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
