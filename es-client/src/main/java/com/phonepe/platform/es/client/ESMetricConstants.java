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

package com.phonepe.platform.es.client;

import lombok.experimental.UtilityClass;

@UtilityClass
public class ESMetricConstants {
    String BASE_METRIC_NAME_PREFIX = "es.client.";

    String LAST_INDEX_CREATION_TIME = "last.index.creation.time";
    String LAST_MAPPING_CREATION_TIME = "last.mapping.creation.time";
    String LAST_SETTING_UPDATE_TIME = "last.settings.update.time";
    String LAST_ALIAS_UPDATE_TIME = "last.alias.update.time";
    String LAST_SHARD_REPLAY_TIME = "last.shard.replay.time";

    String CREATE_INDEX_DURATION = "create.index.duration";
    String CREATE_INDEX = "create.index";

    String UPDATE_ALIAS_DURATION = "update.alias.duration";
    String UPDATE_ALIAS = "update.alias.polling";

    String UPDATE_SETTING_DURATION = "update.setting.duration";
    String UPDATE_SETTING = "update.setting.polling";

    String CREATE_MAPPING_POLLING = "create.mapping.polling";
    String CREATE_MAPPING_DURATION = "create.mapping.duration";

    String GET_INDEX_CHECKPOINT_DURATION = "get.index.checkpoints";

    String GET_MAPPING_POLLING = "get.mapping.polling";
    String GET_MAPPING_DURATION = "get.mapping.duration";

    String GET_SHARDS_CHANGES_POLLING = "get.shard.changes.polling";
    String GET_SHARDS_CHANGES_CONTENT_LENGTH = "get.shards.changes.content.length";
    String GET_SHARDS_CHANGES_DURATION = "get.shards.changes";

    String GET_INDEX_METADATA_POLLING= "get.index.metadata.polling";
    String GET_INDEX_METADATA_CONTENT_LENGTH= "get.index.metadata.content.length";
    String GET_INDEX_METADATA_DURATION= "get.index.metadata";

    String REPLAY_SHARD_CHANGES_POLLING = "replay.shard.changes.polling";
    String REPLAY_SHARD_CHANGES_DURATION = "reply.shard.changes";

    String FETCH_AND_REPLAY_SHARD_CHANGES_POLLING = "fetch.and.replay.shard.changes.polling";
    String FETCH_AND_REPLAY_SHARD_CHANGES_DURATION = "fetch.and.reply.shard.changes";

    String STORE_LARGE_TRANSLOG = "store.large.translog";
    String STORE_LARGE_TRANSLOG_DURATION = "store.large.translog.duration";

    String DELETE_DOCUMENT = "delete.document";
    String DELETE_DOCUMENT_DURATION = "delete.document.duration";

    String GET_LARGE_TRANSLOG = "get.large.translog";
    String GET_LARGE_TRANSLOG_DURATION = "get.large.translog.duration";
    String GET_LARGE_TRANSLOG_CONTENT_LENGTH = "get.large.translog.content.length";

}
