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
public class FetchCheckPointActionMetrics implements Writeable, ToXContentObject {

    private AtomicLong lastFetchCheckPointsTime;
    private AtomicReference<Float> fetchCheckPointsAvgTimeTaken;
    private AtomicLong totalFetchCheckPointsTimeTaken;
    private AtomicLong fetchCheckPointsCounter;

    public FetchCheckPointActionMetrics(){
        this.lastFetchCheckPointsTime = new AtomicLong(0);
        this.fetchCheckPointsAvgTimeTaken = new AtomicReference<>(0.0F);
        this.totalFetchCheckPointsTimeTaken = new AtomicLong(0);
        this.fetchCheckPointsCounter = new AtomicLong(0);
    }
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeLong(lastFetchCheckPointsTime.get());
        out.writeLong(totalFetchCheckPointsTimeTaken.get());
        out.writeLong(fetchCheckPointsCounter.get());
        out.writeFloat(fetchCheckPointsAvgTimeTaken.get());
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("lastFetchCheckPointsTimeTaken", lastFetchCheckPointsTime);
        builder.field("totalFetchCheckPointsTimeTaken", totalFetchCheckPointsTimeTaken);
        builder.field("fetchCheckPointsCounter", fetchCheckPointsCounter);
        builder.field("fetchCheckPointsAvgTimeTaken", fetchCheckPointsAvgTimeTaken);
        builder.endObject();
        return builder;
    }
}
