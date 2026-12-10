package com.phonepe.plaftorm.es.replicator.commons.cluster;

import com.phonepe.plaftorm.es.replicator.commons.interfaces.Lifecycle;

public interface LeaderElector extends Lifecycle {

    void onLeadershipAcquired(Runnable onLeadershipAcquiredCallback);

    void onNotALeader(Runnable onNotALeaderCallback);
}
