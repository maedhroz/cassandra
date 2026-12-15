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

package org.apache.cassandra.distributed.upgrade;

import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.tcm.ClusterMetadata;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MixedModeSSTablesPerReadGuardrailTest extends UpgradeTestBase
{
    private static final String KS = "sstables_per_read_upgrade";
    private static final String TABLE = KS + ".t";
    private static final String SELECT = format("SELECT * FROM %s WHERE k = ?", TABLE);
    private static final int OLD_COORDINATOR = 1;
    private static final int UPGRADED_REPLICA = 2;
    private static final int SSTABLES = 6;
    private static final int WARN_THRESHOLD = 2;
    private static final int FAIL_THRESHOLD = 5;

    private int key;

    @Test
    public void readsAreNotAbortedUntilClusterIsUpgraded() throws Throwable
    {
        new TestCase()
        .nodes(2)
        .nodesToUpgradeOrdered(UPGRADED_REPLICA, OLD_COORDINATOR)
        .upgradesToCurrentFrom(v60) // TODO: This would be v50 if we start this patch in 6.0
        .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK).set("read_thresholds_enabled", true))
        .setup(cluster -> {
            // RF=1 so the partition lives only on the replica that is upgraded first
            cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}", KS));
            cluster.schemaChange(format("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}", TABLE));

            key = keyOwnedByUpgradedReplica(cluster);
            for (int c = 0; c < SSTABLES; c++)
            {
                cluster.coordinator(OLD_COORDINATOR).execute(format("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", TABLE), ConsistencyLevel.ONE, key, c, c);
                cluster.get(UPGRADED_REPLICA).flush(KS);
            }
        })
        .runAfterNodeUpgrade((cluster, node) -> {
            if (node != UPGRADED_REPLICA)
                return;

            ((IInvokableInstance) cluster.get(UPGRADED_REPLICA)).runOnInstance(() -> Guardrails.instance.setSSTablesPerReadThreshold(WARN_THRESHOLD, FAIL_THRESHOLD));

            // While the cluster is mixed, the upgraded coordinator warns rather than aborting...
            SimpleQueryResult result = cluster.coordinator(UPGRADED_REPLICA).executeWithResult(SELECT, ConsistencyLevel.ONE, key);
            assertThat(result.toObjectArrays()).hasNumberOfRows(SSTABLES);
            assertThat(result.warnings()).anyMatch(w -> w.contains("sstables_per_read_warn_threshold"));

            // ...and the old coordinator gets every row rather than an empty result.
            assertThat(cluster.coordinator(OLD_COORDINATOR).execute(SELECT, ConsistencyLevel.ONE, key)).hasNumberOfRows(SSTABLES);
        })
        .runAfterClusterUpgrade(cluster -> {
            Awaitility.waitAtMost(1, TimeUnit.MINUTES).until(() -> minVersionMajor(cluster, UPGRADED_REPLICA) >= 7);

            // Once every node is upgraded, both the local and the remote read are aborted.
            assertThatThrownBy(() -> cluster.coordinator(UPGRADED_REPLICA).execute(SELECT, ConsistencyLevel.ONE, key))
            .hasStackTraceContaining("sstables_per_read_fail_threshold");
            assertThatThrownBy(() -> cluster.coordinator(OLD_COORDINATOR).execute(SELECT, ConsistencyLevel.ONE, key))
            .hasStackTraceContaining("sstables_per_read_fail_threshold");
        })
        .run();
    }

    private static int minVersionMajor(UpgradeableCluster cluster, int node)
    {
        return ((IInvokableInstance) cluster.get(node)).callOnInstance(() -> ClusterMetadata.current().directory.clusterMinVersion.cassandraVersion.major);
    }

    private static int keyOwnedByUpgradedReplica(UpgradeableCluster cluster)
    {
        // with two nodes, node 2 owns the tokens in (token1, token2]
        long token1 = Long.parseLong(cluster.get(OLD_COORDINATOR).config().get("initial_token").toString());
        long token2 = Long.parseLong(cluster.get(UPGRADED_REPLICA).config().get("initial_token").toString());

        for (int k = 0; k < 1000; k++)
        {
            long token = tokenFrom(k);
            if (token > token1 && token <= token2)
                return k;
        }

        throw new AssertionError("No key in [0, 1000) is owned by node " + UPGRADED_REPLICA);
    }
}
