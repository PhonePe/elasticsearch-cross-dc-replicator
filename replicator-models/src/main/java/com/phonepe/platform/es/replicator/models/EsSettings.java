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

package com.phonepe.platform.es.replicator.models;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xcontent.*;

import java.io.IOException;
import java.util.Collections;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class EsSettings implements ToXContentObject, Writeable {

    Settings settings;
    private static final String SETTINGS_FIELD = "settings";

    public EsSettings(final StreamInput input) throws IOException {
            this.settings = Settings.readSettingsFromStream(input);

    }

    public void writeTo(final StreamOutput out) throws IOException {
        Settings.writeSettingsToStream(settings, out);
    }

    public static final ObjectParser<EsSettings, Void> PARSER =
            new ObjectParser<>(
                    SETTINGS_FIELD,
                    false,
                    EsSettings::new
            );


    static {
        PARSER.declareObject(EsSettings::setSettings , (x, y) -> Settings.fromXContent(x), new ParseField(SETTINGS_FIELD));
    }
    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        if(settings != null) {
            builder.startObject(SETTINGS_FIELD);
            settings.toXContent(builder, new ToXContent.MapParams(Collections.singletonMap("flat_settings", "true")));
            builder.endObject();
        }
        builder.endObject();
        return builder;
    }

    public static EsSettings fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }
}
