package com.phonepe.platform.es.replication.plugin.actions.stats;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;


public class PluginStatsRequestTest extends AbstractWireSerializingTestCase<PluginStatsRequest> {

    @Override
    protected Writeable.Reader<PluginStatsRequest> instanceReader() {
        return PluginStatsRequest::new;
    }

    @Override
    protected PluginStatsRequest createTestInstance() {
        return new PluginStatsRequest();
    }
}
