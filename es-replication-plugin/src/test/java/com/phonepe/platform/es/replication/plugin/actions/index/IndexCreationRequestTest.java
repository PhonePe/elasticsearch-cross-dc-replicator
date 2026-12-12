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

package com.phonepe.platform.es.replication.plugin.actions.index;

import java.io.IOException;
import lombok.val;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.Index;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.HashMap;


public class IndexCreationRequestTest extends AbstractWireSerializingTestCase<IndexCreationRequest> {

    @Override
    protected Writeable.Reader<IndexCreationRequest> instanceReader() {
        return IndexCreationRequest::new;
    }

    @Override
    protected IndexCreationRequest createTestInstance() {
        val index =  new Index("test", "DTZiEVDpRoK0GRMuoFIgMQ");

        val settingMap = new HashMap<String,Object>();
        settingMap.put("index.codec","lucene_default");
        settingMap.put("index.compound_format","false");
        settingMap.put("index.creation_date","1713767926671");
        settingMap.put("index.force_memory_term_dictionary","true");
        settingMap.put("index.number_of_replicas","1");
        settingMap.put("index.number_of_shards","2");
        settingMap.put("index.provided_name","test");
        settingMap.put("index.routing.allocation.include._tier_preference","data_content");
        settingMap.put("index.shard.check_on_startup","true");
        settingMap.put("index.tests.seed","-3739648838639356853");
        settingMap.put("index.translog.flush_threshold_size","1pb");
        settingMap.put("index.translog.sync_interval","1452ms");
        settingMap.put("index.unassigned.node_left.delayed_timeout","0");
        settingMap.put("index.uuid","DTZiEVDpRoK0GRMuoFIgMQ");
        settingMap.put("index.version.created","7170899");

        return new IndexCreationRequest(index.getName(), settingMap);
    }

    @Override
    protected IndexCreationRequest mutateInstance(IndexCreationRequest instance) throws IOException {
        val mutatedSettings = new HashMap<>(instance.getSettings());
        mutatedSettings.put("index.new_setting", "new_value");
        return new IndexCreationRequest(instance.getIndices() + "_mutated", mutatedSettings);
    }

}