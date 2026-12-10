package com.phonepe.plaftorm.es.replicator.commons.estimator;

import java.util.List;

public interface MessageFragmenter<R, T> {
    boolean tryAssemble(T datum);
    List<R> fragment(List<T> messages);
}
