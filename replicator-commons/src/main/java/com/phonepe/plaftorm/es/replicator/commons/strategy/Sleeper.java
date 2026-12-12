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

package com.phonepe.plaftorm.es.replicator.commons.strategy;

/**
 * Interface for thread sleeping operations.
 * This abstraction allows for easier testing by enabling mocking of sleep behavior.
 */
public interface Sleeper {
    
    /**
     * Sleeps for the specified duration.
     * 
     * @param millis the duration to sleep in milliseconds
     * @throws InterruptedException if the current thread is interrupted
     */
    void sleep(long millis) throws InterruptedException;
    
    /**
     * Default implementation that delegates to Thread.sleep().
     */
    Sleeper DEFAULT = Thread::sleep;
}
