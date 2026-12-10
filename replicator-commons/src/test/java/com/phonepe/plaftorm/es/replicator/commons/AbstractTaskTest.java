package com.phonepe.plaftorm.es.replicator.commons;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class AbstractTaskTest {

    private static class TestTask extends AbstractTask {
        private final AtomicInteger executeCount = new AtomicInteger(0);
        private boolean throwOnExecute = false;

        TestTask(String id) {
            super(id);
        }

        @Override
        public void execute() {
            if (throwOnExecute) {
                throw new RuntimeException("execute failed");
            }
            executeCount.incrementAndGet();
        }

        int getExecuteCount() {
            return executeCount.get();
        }

        void setThrowOnExecute(boolean throwOnExecute) {
            this.throwOnExecute = throwOnExecute;
        }
    }

    private TestTask task;

    @BeforeEach
    void setUp() {
        task = new TestTask("test-task-id");
    }

    @Test
    void testIdReturnsCorrectId() {
        assertEquals("test-task-id", task.id());
    }

    @Test
    void testStartExecutesTask() throws Exception {
        task.start();
        assertEquals(1, task.getExecuteCount());
    }

    @Test
    void testStartCanBeCalledMultipleTimes() throws Exception {
        task.start();
        task.start();
        assertEquals(2, task.getExecuteCount());
    }

    @Test
    void testCancelPreventsExecution() throws Exception {
        task.cancel();
        task.start();
        assertEquals(0, task.getExecuteCount());
    }

    @Test
    void testCancelAfterStartDoesNotAffectPreviousExecution() throws Exception {
        task.start();
        assertEquals(1, task.getExecuteCount());
        task.cancel();
        task.start();
        assertEquals(1, task.getExecuteCount());
    }

    @Test
    void testStopDoesNotThrow() {
        assertDoesNotThrow(() -> task.stop());
    }

    @Test
    void testStartAfterStopExecutesAgain() throws Exception {
        task.start();
        task.stop();
        task.start();
        assertEquals(2, task.getExecuteCount());
    }

    @Test
    void testExecuteExceptionPropagates() {
        task.setThrowOnExecute(true);
        assertThrows(RuntimeException.class, () -> task.start());
    }

    @Test
    void testStartAfterCancelLogsAndSkips() {
        task.cancel();
        assertDoesNotThrow(() -> task.start());
        assertEquals(0, task.getExecuteCount());
    }
}

