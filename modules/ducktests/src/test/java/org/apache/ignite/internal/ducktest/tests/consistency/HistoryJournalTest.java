/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.internal.ducktest.tests.consistency;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Tests history publication and shutdown without an Ignite cluster. */
public class HistoryJournalTest {
    /** @throws Exception If the writer is interrupted. */
    @Test
    public void testFirstEventVisibleBeforeClose() throws Exception {
        CountDownLatch flushed = new CountDownLatch(1);
        StringWriter dst = new StringWriter() {
            @Override public void flush() {
                flushed.countDown();
            }
        };

        try (HistoryJournal journal = new HistoryJournal(new BufferedWriter(dst), 4)) {
            assertTrue(journal.publish("first invocation"));
            assertTrue("The journal must flush its first event while still open", flushed.await(5, TimeUnit.SECONDS));
            assertEquals("first invocation\n", dst.toString());
        }
    }

    /**
     * Events from different callers reach the file in publication order before close returns.
     *
     * @throws Exception If a publisher cannot finish.
     */
    @Test
    public void testCloseDrainsInPublicationOrder() throws Exception {
        StringWriter dst = new StringWriter();
        HistoryJournal journal = new HistoryJournal(new BufferedWriter(dst), 2);

        try (journal) {
            assertTrue(journal.publish("first outcome"));

            FutureTask<Boolean> next = new FutureTask<>(() -> journal.publish("next invocation"));

            new Thread(next).start();

            assertTrue(next.get(5, TimeUnit.SECONDS));
        }

        assertFalse(journal.failed());
        assertEquals("first outcome\nnext invocation\n", dst.toString());
    }

    /**
     * Available space lets a producer proceed. A sink failure releases a producer waiting on a full queue.
     *
     * @throws Exception If a publisher cannot finish.
     */
    @Test
    public void testWriterFailureReleasesWaitingPublisher() throws Exception {
        checkWaitingPublisher(true);
    }

    /**
     * The writer accepts all three events when space becomes available.
     *
     * @throws Exception If a publisher cannot finish.
     */
    @Test
    public void testWriterRecoversFromFullQueue() throws Exception {
        checkWaitingPublisher(false);
    }

    /**
     * @param fail Whether the sink throws after it has waited.
     * @throws Exception If a publisher cannot finish.
     */
    private void checkWaitingPublisher(boolean fail) throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        StringBuilder dst = new StringBuilder();

        Writer sink = new Writer() {
            @Override public void write(char[] chars, int off, int len) throws IOException {
                writing.countDown();

                try {
                    if (!release.await(5, TimeUnit.SECONDS))
                        throw new IOException("test did not release the sink");
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();

                    throw new IOException(e);
                }

                if (fail)
                    throw new IOException("test sink failure");

                dst.append(chars, off, len);
            }

            @Override public void flush() {
                // No-op.
            }

            @Override public void close() {
                // No-op.
            }
        };

        HistoryJournal journal = new HistoryJournal(new BufferedWriter(sink, 1), 1);

        try (journal) {
            try {
                assertTrue(journal.publish("first event"));
                assertTrue(writing.await(5, TimeUnit.SECONDS));
                assertTrue(journal.publish("second event"));
                assertEquals(0, journal.waitCount());

                CountDownLatch publishing = new CountDownLatch(1);

                FutureTask<Boolean> blocked = new FutureTask<>(() -> {
                    publishing.countDown();

                    return journal.publish("third event");
                });

                new Thread(blocked).start();

                assertTrue(publishing.await(5, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> blocked.get(100, TimeUnit.MILLISECONDS));

                release.countDown();

                assertEquals(!fail, blocked.get(5, TimeUnit.SECONDS));
                assertEquals(fail, journal.failed());
                assertEquals(1, journal.waitCount());
                assertTrue(journal.waitNanos() > 0);
            }
            finally {
                release.countDown();
            }
        }

        if (!fail)
            assertEquals("first event\nsecond event\nthird event\n", dst.toString());
    }
}
