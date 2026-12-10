/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.Map;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.agent.ByteBuddyAgent;
import net.bytebuddy.dynamic.loading.ClassReloadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.lang.String.format;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

// The queryIndexEvents body is replaced with one that binds the watermark as a Date, so these tests exercise the
// watermark logic in pollIndexEvents rather than the timestamp bind failure covered by SystemDistributedKeyspaceIndexStatusTest.
public class IndexStatusManagerPollingTest extends CQLTester
{
    // A peer NodeId that no real node uses, since processEvents skips events from the local node.
    private static final int PEER = 99;
    private static final String PEER_INDEX = "ks.idx";

    @BeforeClass
    public static void bindWatermarkAsDate()
    {
        ByteBuddyAgent.install();
        new ByteBuddy().redefine(SystemDistributedKeyspace.class)
                       .method(named("queryIndexEvents"))
                       .intercept(MethodDelegation.to(DateBoundQueryIndexEvents.class))
                       .make()
                       .load(SystemDistributedKeyspace.class.getClassLoader(), ClassReloadingStrategy.fromInstalledAgent());
    }

    @Before
    public void clearTodaysEvents()
    {
        QueryProcessor.executeInternal(format("DELETE FROM %s.%s WHERE date = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_EVENTS),
                                       today());
        setWatermark(0);
    }

    @After
    public void removePeer()
    {
        QueryProcessor.executeInternal(format("DELETE FROM %s.%s WHERE node_id = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                       PEER);
        synchronized (IndexStatusManager.instance)
        {
            IndexStatusManager.instance.peerIndexStatus.remove(new NodeId(PEER));
        }
    }

    // pollIndexEvents treats lastPollTimestampMillis == 0 as "never polled", but sets it from processEvents(), which
    // returns 0 when today's index_events partition has no rows. On a day without status changes the watermark stays at
    // 0, so every poll takes the first-poll branch and rescans index_build_status.
    @Test
    public void pollDoesNotRepeatFullScanWhenNoEventsToday()
    {
        long scansBefore = statusTableRangeReads();
        poll();
        poll();
        poll();
        long fullScans = statusTableRangeReads() - scansBefore;

        int eventsToday = QueryProcessor.executeInternal(format("SELECT index_name FROM %s.%s WHERE date = ?",
                                                                SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_EVENTS),
                                                         today()).size();
        assertEquals("Precondition: today's index_events partition should stay empty while polling", 0, eventsToday);
        assertEquals("Three polls with no events today ran " + fullScans + " full scans of index_build_status (watermark=" + getWatermark() + ')',
                     1, fullScans);
    }

    // event_time comes from the writing node's clock, and pollIndexEvents reads only events with event_time strictly
    // after its watermark. An event from a node whose clock runs behind lands before the watermark and is skipped. Once
    // the watermark is non-zero, refreshFromFullTable no longer runs, so the correct row in index_build_status is never
    // read, and the peer keeps the stale status until it restarts.
    @Test
    public void eventFromLaggingClockIsApplied()
    {
        insertPeerEvent(new Date(), Index.Status.BUILD_SUCCEEDED);
        poll();
        long watermark = getWatermark();
        assertTrue("Precondition: the first poll should set the watermark from today's event", watermark > 0);

        // The peer reports BUILD_FAILED with an event stamped one second behind the watermark.
        QueryProcessor.executeInternal(format("INSERT INTO %s.%s (node_id, keyspace_name, index_name, status) VALUES (?, ?, ?, ?)",
                                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                       PEER, "ks", "idx", Index.Status.BUILD_FAILED.toString());
        insertPeerEvent(new Date(watermark - 1000), Index.Status.BUILD_FAILED);
        poll();
        poll();

        Index.Status seen;
        synchronized (IndexStatusManager.instance)
        {
            Map<String, Index.Status> statuses = IndexStatusManager.instance.peerIndexStatus.get(new NodeId(PEER));
            seen = statuses == null ? null : statuses.get(PEER_INDEX);
        }
        assertEquals("The peer's BUILD_FAILED event stamped 1s behind the watermark was not applied", Index.Status.BUILD_FAILED, seen);
    }

    private static void insertPeerEvent(Date eventTime, Index.Status status)
    {
        QueryProcessor.executeInternal(format("INSERT INTO %s.%s (date, event_time, index_name, node_id, event) VALUES (?, ?, ?, ?, ?)",
                                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_EVENTS),
                                       today(), eventTime, PEER_INDEX, PEER, status.toString());
    }

    private static long statusTableRangeReads()
    {
        return ColumnFamilyStore.getIfExists(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS)
                                .metric.rangeLatency.latency.getCount();
    }

    private static String today()
    {
        return LocalDate.now(ZoneOffset.UTC).toString();
    }

    private static void poll()
    {
        try
        {
            Method method = IndexStatusManager.class.getDeclaredMethod("pollIndexEvents");
            method.setAccessible(true);
            method.invoke(IndexStatusManager.instance);
        }
        catch (ReflectiveOperationException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static long getWatermark()
    {
        try
        {
            return watermarkField().getLong(IndexStatusManager.instance);
        }
        catch (ReflectiveOperationException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static void setWatermark(long value)
    {
        try
        {
            watermarkField().setLong(IndexStatusManager.instance, value);
        }
        catch (ReflectiveOperationException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static Field watermarkField() throws NoSuchFieldException
    {
        Field field = IndexStatusManager.class.getDeclaredField("lastPollTimestampMillis");
        field.setAccessible(true);
        return field;
    }

    public static class DateBoundQueryIndexEvents
    {
        @SuppressWarnings("unused")
        public static UntypedResultSet queryIndexEvents(String date, long sinceTimestampMillis)
        {
            String query = format("SELECT index_name, node_id, event, event_time FROM %s.%s WHERE date = ? AND event_time > ?",
                                  SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_EVENTS);
            try
            {
                return QueryProcessor.execute(query, ConsistencyLevel.QUORUM, date, new Date(sinceTimestampMillis));
            }
            catch (Exception e)
            {
                return QueryProcessor.execute(query, ConsistencyLevel.ONE, date, new Date(sinceTimestampMillis));
            }
        }
    }
}
