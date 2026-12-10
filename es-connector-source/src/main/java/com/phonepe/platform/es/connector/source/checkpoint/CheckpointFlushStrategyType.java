package com.phonepe.platform.es.connector.source.checkpoint;

public enum CheckpointFlushStrategyType {
    PERIODIC() {
        @Override
        public <T> T accept(final Visitor<T> visitor) {
            return visitor.visitPeriodic();
        }
    },

    NOOP() {
        @Override
        public <T> T accept(final Visitor<T> visitor) {
            return visitor.visitNoop();
        }
    },

    ALWAYS() {
        @Override
        public <T> T accept(final Visitor<T> visitor) {
            return visitor.visitAlways();
        }
    };

    public abstract <T> T accept(Visitor<T> visitor);

    interface Visitor<T> {
        T visitPeriodic();
        T visitNoop();

        T visitAlways();
    }
}
