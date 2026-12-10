package com.phonepe.platform.es.replication.plugin.metrics;

import com.phonepe.platform.es.replication.plugin.injection.PluginProvider;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.common.inject.Provider;
import org.elasticsearch.common.inject.Singleton;

@Singleton
public class MetricsHandler {

    private final Provider<PluginProvider> pluginProvider;
    private final PluginMetrics pluginMetrics;

    @Inject
    public MetricsHandler(Provider<PluginProvider> pluginProviderProvider) {
        this.pluginProvider = pluginProviderProvider;
        pluginMetrics = pluginProvider.get().get();
    }

    public void recordTransportFetchCheckPointsActionMetrics(long startTime, long endTime){
        pluginMetrics.getPluginOpsMetrics().getOpsRead().incrementAndGet();

        FetchCheckPointActionMetrics fetchCheckPointActionMetrics =  pluginMetrics.getFetchCheckPointActionMetrics();
        long totalTime = fetchCheckPointActionMetrics.getTotalFetchCheckPointsTimeTaken().addAndGet(endTime - startTime);
        long counter = fetchCheckPointActionMetrics.getFetchCheckPointsCounter().incrementAndGet();
        fetchCheckPointActionMetrics.getFetchCheckPointsAvgTimeTaken().set((float) (totalTime/(double) counter));
        fetchCheckPointActionMetrics.getLastFetchCheckPointsTime().set(endTime);
    }

    public void recordTransportFetchCheckPointsFailureMetrics(){
        pluginMetrics.getPluginOpsMetrics().getOpsReadFailures().incrementAndGet();
    }


    public void recordTransportFetchMetaDataMetrics(long startTime, long endTime){
        pluginMetrics.getPluginOpsMetrics().getLastReadOpsTime().set(endTime);
        pluginMetrics.getPluginOpsMetrics().getOpsRead().incrementAndGet();

        FetchMetaDataActionMetrics fetchMetaDataActionMetrics = pluginMetrics.getFetchMetaDataActionMetrics();
        long counter = fetchMetaDataActionMetrics.getFetchMetaDataCounter().incrementAndGet();
        long totalTime = fetchMetaDataActionMetrics.getTotalFetchMetaDataTimeTaken().addAndGet(endTime- startTime);
        fetchMetaDataActionMetrics.getFetchMetaDataAvgTimeTaken().set((float) (totalTime/(double) counter));
        fetchMetaDataActionMetrics.getLastFetchMetaDataTimeTaken().set(endTime - startTime);
    }

    public void recordTransportFetchMetaDataFailureMetrics(){
        pluginMetrics.getPluginOpsMetrics().getOpsReadFailures().incrementAndGet();
    }

    public void recordGetChangesActionMetrics(long startTime, long endTime){
        pluginMetrics.getPluginOpsMetrics().getLastReadOpsTime().set(System.currentTimeMillis());
        pluginMetrics.getPluginOpsMetrics().getOpsRead().incrementAndGet();
        FetchChangesActionMetrics fetchChangesActionMetrics = pluginMetrics.getFetchChangesActionMetrics();

        long counter  = fetchChangesActionMetrics.getChangesFetchCounter().incrementAndGet();
        long totalTime = fetchChangesActionMetrics.getChangesFetchTotalTime().addAndGet(endTime - startTime);
        fetchChangesActionMetrics.getLastChangesFetchTime().set(endTime);

        fetchChangesActionMetrics.getChangesFetchAvgTime().set((float)totalTime/counter);
    }

    public void recordGetChangesActionFailureMetrics(){
        pluginMetrics.getPluginOpsMetrics().getOpsReadFailures().incrementAndGet();
    }

    public void recordGetReplayChangesMetrics(long startTime, long endTime){
        pluginMetrics.getPluginOpsMetrics().getTotalWriteTime().addAndGet(endTime-startTime);
        pluginMetrics.getPluginOpsMetrics().getLastWriteOpsTime().set(endTime);
        pluginMetrics.getPluginOpsMetrics().getOpsWritten().incrementAndGet();

        ReplayChangesActionMetrics replayChangesActionMetrics = pluginMetrics.getReplayChangesActionMetrics();
        replayChangesActionMetrics.getLastChangesReplayedAt().set(endTime);
        replayChangesActionMetrics.getLastChangesReplayingTimeTaken().set(endTime - startTime);
        long counter = replayChangesActionMetrics.getChangesReplayCounter().incrementAndGet();
        long totalTime = replayChangesActionMetrics.getTotalTimeTakenToReplay().addAndGet(endTime-startTime);
        replayChangesActionMetrics.getReplayingAvgTimeTaken().set((float) (totalTime/(double) counter));
    }

    public void recordGetReplayChangesFailureMetrics(){
        pluginMetrics.getPluginOpsMetrics().getOpsWriteFailure().incrementAndGet();
    }
}
