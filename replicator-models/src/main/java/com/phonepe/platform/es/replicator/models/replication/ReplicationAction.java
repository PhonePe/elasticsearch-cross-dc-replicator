package com.phonepe.platform.es.replicator.models.replication;

public enum ReplicationAction {
    START() {
        @Override
        public <T> T accept(final ReplicationStateVisitor<T> visitor) {
            return visitor.visitStart();
        }
    },
    STOP() {
        @Override
        public <T> T accept(final ReplicationStateVisitor<T> visitor) {
            return visitor.visitStop();
        }
    };

    public abstract <T> T accept(ReplicationStateVisitor<T> visitor);


    public interface ReplicationStateVisitor<T> {
        T visitStart();
        T visitStop();
    }
}
