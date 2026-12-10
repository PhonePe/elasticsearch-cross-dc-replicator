package com.phonepe.plaftorm.es.replicator.commons.estimator;

import com.phonepe.platform.es.replicator.models.SerializedTranslog;
import com.phonepe.platform.es.replicator.models.SizeEstimationUtil;
import lombok.experimental.UtilityClass;

@UtilityClass
public class JsonUtils {
    private static final int EMPTY_SERIALIZED_JSON_SIZE = SizeEstimationUtil.computeBaseSize(SerializedTranslog.class);

    public int getSerializeSize(SerializedTranslog translog) {
        return EMPTY_SERIALIZED_JSON_SIZE
                + translog.getTranslogBytes().length()
                + String.valueOf(translog.getSeqNo()).length()
                + String.valueOf(translog.getPrimaryTerm()).length()
                + translog.getOpType().length()
                + 4;
    }
}
