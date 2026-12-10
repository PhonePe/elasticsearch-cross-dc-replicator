package com.phonepe.platform.es.replication.plugin.leases;

import lombok.experimental.UtilityClass;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.Client;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.seqno.RetentionLeaseActions;
import org.elasticsearch.index.seqno.RetentionLeaseAlreadyExistsException;
import org.elasticsearch.index.seqno.RetentionLeaseInvalidRetainingSeqNoException;
import org.elasticsearch.index.seqno.RetentionLeaseNotFoundException;
import org.elasticsearch.index.shard.ShardId;

import java.util.Locale;
import java.util.Optional;

@UtilityClass
public class RetentionLeaseUtil {
    public static String retentionLeaseIdForShard(
            final String clusterId,
            final String prefix,
            final ShardId shardId
    ) {
        return String.format(
                Locale.ROOT,
                "%s:%s:%s",
                clusterId,
                prefix,
                shardId
        );
    }
    public static void asyncAddRetentionLease(
            final ShardId sourceShardId,
            final String retentionLeaseId,
            final long retainingSequenceNumber,
            final Client client,
            final ActionListener<ActionResponse.Empty> listener
    ) {
        final RetentionLeaseActions.AddRequest request = new RetentionLeaseActions.AddRequest(
                sourceShardId,
                retentionLeaseId,
                retainingSequenceNumber,
                "esr"
        );
        client.execute(RetentionLeaseActions.Add.INSTANCE, request, listener);
    }

    public static Optional<RetentionLeaseAlreadyExistsException> syncAddRetentionLease(
            final ShardId sourceShardId,
            final String retentionLeaseId,
            final long retainingSequenceNumber,
            final Client remoteClient,
            final TimeValue timeout) {
        try {
            final PlainActionFuture<ActionResponse.Empty> response = new PlainActionFuture<>();
            asyncAddRetentionLease(sourceShardId, retentionLeaseId, retainingSequenceNumber, remoteClient, response);
            response.actionGet(timeout);
            return Optional.empty();
        } catch (final RetentionLeaseAlreadyExistsException e) {
            return Optional.of(e);
        }
    }

    public static Optional<Exception> syncRenewRetentionLease(
            final ShardId sourceShardId,
            final String retentionLeaseId,
            final long retainingSequenceNumber,
            final Client remoteClient,
            final TimeValue timeout
    ) {
        try {
            final PlainActionFuture<ActionResponse.Empty> response = new PlainActionFuture<>();
            asyncRenewRetentionLease(sourceShardId, retentionLeaseId, retainingSequenceNumber, remoteClient, response);
            response.actionGet(timeout);
            return Optional.empty();
        } catch (final RetentionLeaseNotFoundException | RetentionLeaseInvalidRetainingSeqNoException e) {
            return Optional.of(e);
        }
    }

    public static void asyncRenewRetentionLease(
            final ShardId sourceShardId,
            final String retentionLeaseId,
            final long retainingSequenceNumber,
            final Client client,
            final ActionListener<ActionResponse.Empty> listener
    ) {
        final RetentionLeaseActions.RenewRequest request = new RetentionLeaseActions.RenewRequest(
                sourceShardId,
                retentionLeaseId,
                retainingSequenceNumber,
                "esr"
        );
        client.execute(RetentionLeaseActions.Renew.INSTANCE, request, listener);
    }
}
