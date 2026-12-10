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

package org.apache.cassandra.distributed.test.sai;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.lang.String.format;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.sai.SAIUtil.waitForIndexQueryable;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class IndexStatusPropagationThreadingTest extends TestBaseImpl
{
    private static final String CREATE_KEYSPACE = "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}";
    private static final String CREATE_TABLE = "CREATE TABLE %s.t (pk int PRIMARY KEY, a int, b int, c int)";
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX %s ON %s.t(%s) USING 'StorageAttachedIndex'";

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        cluster = init(Cluster.build(3)
                              .withConfig(config -> config.with(GOSSIP).with(NETWORK)
                                                          .set("index_status_poll_interval_in_seconds", "0"))
                              .withInstanceInitializer(WriteProbe::install)
                              .start());
    }

    @AfterClass
    public static void teardownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetProbes()
    {
        cluster.filters().reset();
        for (IInvokableInstance instance : cluster)
            instance.runOnInstance(() -> WriteProbe.RECORDS.clear());
    }

    // propagateLocalIndexStatus is synchronized and runs its table writes inline. For DROPPED that means a QUORUM delete
    // with a ONE retry, a blocking flush, and a QUORUM event insert. The schema listener applies index drops on the
    // GlobalLogFollower thread, so these writes hold the IndexStatusManager monitor that every index read needs, and they
    // block the application of later metadata epochs. The gossip path avoids this by submitting its update to
    // statusPropagationExecutor.
    @Test
    public void indexDropDoesNotWriteUnderMonitorOrOnLogThread() throws Exception
    {
        String ks = "drop_threading_ks";
        createKeyspaceWithIndexes(ks, "drop_a", "a", "drop_b", "b", "drop_c", "c");
        cluster.coordinator(1).execute(format("INSERT INTO %s.t (pk, a, b, c) VALUES (0, 0, 0, 0)", ks), ConsistencyLevel.ALL);

        cluster.schemaChange(format("DROP INDEX %s.drop_a", ks));
        List<String> writes = records(cluster.get(1)).stream()
                                                     .filter(r -> r.startsWith("setIndexRemoved") || r.startsWith("recordIndexEvent"))
                                                     .collect(Collectors.toList());
        assertFalse("Expected the drop to write status rows on node1", writes.isEmpty());

        // With node1's mutations dropped, each QUORUM write in the drop waits for write_request_timeout while holding the monitor.
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).drop();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        long queryMillis;
        try
        {
            Future<?> drop = executor.submit(() -> cluster.schemaChange(format("DROP INDEX %s.drop_b", ks)));
            Thread.sleep(500);
            long start = System.nanoTime();
            cluster.coordinator(1).execute(format("SELECT pk FROM %s.t WHERE c = 0", ks), ConsistencyLevel.ONE);
            queryMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            cluster.filters().reset();
            drop.get(60, TimeUnit.SECONDS);
        }
        finally
        {
            executor.shutdownNow();
        }

        List<String> underLock = writes.stream().filter(r -> r.contains("lock=true")).collect(Collectors.toList());
        List<String> onLogThread = writes.stream().filter(r -> r.contains("log=true")).collect(Collectors.toList());
        assertTrue("Status writes for DROP INDEX ran while holding the IndexStatusManager monitor: " + underLock, underLock.isEmpty());
        assertTrue("Status writes for DROP INDEX ran on the metadata log thread: " + onLogThread, onLogThread.isEmpty());
        assertTrue("An SAI query on another index took " + queryMillis + "ms while a DROP INDEX was propagating", queryMillis < 1000);
    }

    // setIndexRemoved issues a distributed QUORUM DELETE and then calls forceBlockingFlush on index_build_status. A local
    // flush does nothing for the durability or visibility of a distributed write, and the local node may not replicate
    // that node_id partition. The flush runs inside propagateLocalIndexStatus, so it waits on the post-flush executor
    // while holding the IndexStatusManager monitor on the metadata log thread.
    @Test
    public void dropIndexDoesNotFlushStatusTable()
    {
        String ks = "drop_flush_ks";
        createKeyspaceWithIndexes(ks, "flush_a", "a");

        cluster.schemaChange(format("DROP INDEX %s.flush_a", ks));

        List<String> flushes = records(cluster.get(1)).stream()
                                                      .filter(r -> r.startsWith("forceBlockingFlush|" + SystemDistributedKeyspace.INDEX_BUILD_STATUS))
                                                      .collect(Collectors.toList());
        assertTrue("DROP INDEX ran " + flushes.size() + " blocking flushes of index_build_status: " + flushes, flushes.isEmpty());
    }

    private static void createKeyspaceWithIndexes(String ks, String... indexesAndColumns)
    {
        cluster.schemaChange(format(CREATE_KEYSPACE, ks));
        cluster.schemaChange(format(CREATE_TABLE, ks));
        for (int i = 0; i < indexesAndColumns.length; i += 2)
            cluster.schemaChange(format(CREATE_INDEX, indexesAndColumns[i], ks, indexesAndColumns[i + 1]));
        waitForIndexQueryable(cluster, ks);
        for (IInvokableInstance instance : cluster)
            instance.runOnInstance(() -> WriteProbe.RECORDS.clear());
    }

    private static List<String> records(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> new ArrayList<>(WriteProbe.RECORDS));
    }

    public static class WriteProbe
    {
        public static final ConcurrentLinkedQueue<String> RECORDS = new ConcurrentLinkedQueue<>();

        @SuppressWarnings({ "unused", "resource" })
        static void install(ClassLoader loader, int node)
        {
            new ByteBuddy().rebase(SystemDistributedKeyspace.class)
                           .method(named("setIndexRemoved")).intercept(MethodDelegation.to(SetIndexRemoved.class))
                           .method(named("recordIndexEvent")).intercept(MethodDelegation.to(RecordIndexEvent.class))
                           .method(named("forceBlockingFlush")).intercept(MethodDelegation.to(ForceBlockingFlush.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        static void record(String method, String detail)
        {
            boolean onLogThread = false;
            for (StackTraceElement frame : Thread.currentThread().getStackTrace())
            {
                String className = frame.getClassName();
                if (className.startsWith("org.apache.cassandra.tcm.listeners.SchemaListener") || className.startsWith("org.apache.cassandra.tcm.log.LocalLog"))
                {
                    onLogThread = true;
                    break;
                }
            }
            RECORDS.add(String.join("|", method, detail,
                                    "lock=" + Thread.holdsLock(IndexStatusManager.instance),
                                    "log=" + onLogThread,
                                    "thread=" + Thread.currentThread().getName()));
        }

        public static class SetIndexRemoved
        {
            @SuppressWarnings("unused")
            public static void setIndexRemoved(NodeId nodeId, String keyspace, String index, @SuperCall Callable<?> zuper) throws Exception
            {
                record("setIndexRemoved", keyspace + '.' + index);
                zuper.call();
            }
        }

        public static class RecordIndexEvent
        {
            @SuppressWarnings("unused")
            public static void recordIndexEvent(NodeId nodeId, String keyspace, String index, Index.Status status, @SuperCall Callable<?> zuper) throws Exception
            {
                record("recordIndexEvent", keyspace + '.' + index + '=' + status);
                zuper.call();
            }
        }

        public static class ForceBlockingFlush
        {
            @SuppressWarnings("unused")
            public static void forceBlockingFlush(String table, ColumnFamilyStore.FlushReason reason, @SuperCall Callable<?> zuper) throws Exception
            {
                record("forceBlockingFlush", table);
                zuper.call();
            }
        }
    }
}
