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

package org.apache.cassandra.schema;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Date;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.index.Index;

import static java.lang.String.format;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class SystemDistributedKeyspaceIndexStatusTest extends CQLTester
{
    // queryIndexEvents binds the watermark as a long to "event_time > ?", but event_time is a timestamp column. Internal
    // query options convert bind values with TimestampType.decomposeUntyped(), which casts to Date and throws
    // ClassCastException before the query runs. The QUORUM attempt and the ONE retry both fail this way, the inner catch
    // returns null without logging, and pollIndexEvents never processes an event.
    @Test
    public void queryIndexEventsReturnsTodaysEvents()
    {
        String today = LocalDate.now(ZoneOffset.UTC).toString();
        QueryProcessor.executeInternal(format("INSERT INTO %s.%s (date, event_time, index_name, node_id, event) VALUES (?, ?, ?, ?, ?)",
                                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_EVENTS),
                                       today, new Date(), "ks.idx", 99, Index.Status.BUILD_SUCCEEDED.toString());

        String failure;
        try
        {
            QueryProcessor.execute(format("SELECT index_name FROM %s.%s WHERE date = ? AND event_time > ?",
                                          SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_EVENTS),
                                   ConsistencyLevel.ONE, today, 0L);
            failure = "none";
        }
        catch (Throwable t)
        {
            failure = t.getClass().getName() + ": " + t.getMessage();
        }

        UntypedResultSet results = SystemDistributedKeyspace.queryIndexEvents(today, 0L);
        assertNotNull("queryIndexEvents returned null for a partition with an event. " +
                      "Binding the same query with a long timestamp throws: " + failure, results);
        assertTrue("Expected the inserted event in today's partition", results.size() > 0);
    }
}
