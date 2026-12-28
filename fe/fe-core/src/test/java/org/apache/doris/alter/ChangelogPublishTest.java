// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.alter;

import org.apache.doris.alter.ChangelogPublish.Authorization;
import org.apache.doris.alter.ChangelogPublish.Endpoint;
import org.apache.doris.alter.ChangelogPublish.Progress;
import org.apache.doris.alter.ChangelogPublish.Reply;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.ThriftServerContext;
import org.apache.doris.common.ThriftServerEventProcessor;
import org.apache.doris.common.io.Text;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationRecord;
import org.apache.doris.persist.ChangelogSwitchInfo.Placement;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogReplicaActivation;
import org.apache.doris.thrift.TChangelogReplicaLookup;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.thrift.TKeysType;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTabletRole;
import org.apache.doris.thrift.TTabletSchema;
import org.apache.doris.transaction.ChangelogWriteMapping;

import com.google.common.collect.ImmutableMap;
import com.google.gson.JsonObject;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

class ChangelogPublishTest {
    private TCreateTabletReq template(long partition, long start) {
        TTabletSchema schema = new TTabletSchema();
        schema.setSchemaHash(4444);
        schema.setShortKeyColumnCount((short) 1);
        schema.setKeysType(TKeysType.DUP_KEYS);
        schema.setStorageType(TStorageType.COLUMN);
        schema.addToColumns(new TColumn("k", new TColumnType(TPrimitiveType.INT)).setColUniqueId(8));
        return new TCreateTabletReq(0, schema).setBaseTabletId(0).setReplicaId(0)
                .setTabletRole(TTabletRole.TABLET_ROLE_CHANGELOG).setBaseSchemaHash(0)
                .setTableId(123).setPartitionId(partition).setVersion(start);
    }

    private String encode(TCreateTabletReq create) throws Exception {
        return Base64.getEncoder().encodeToString(new TSerializer(new TCompactProtocol.Factory()).serialize(create));
    }

    private JsonObject image(String quiet) throws Exception {
        ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                .setNeedHistoricalValue(false).setEntries(List.of(new TChangelogWriteColumnMapping()
                        .setSourceColumnUniqueId(1).setCurrentColumnUniqueId(8))));
        Placement placement = new Placement(82, Map.of(456L, encode(template(456, 5)), 457L, quiet), Map.of(
                201L, new ReplicaPair(456, 101, 91, 987, 102, 202),
                203L, new ReplicaPair(456, 101, 92, 988, 102, 204),
                205L, new ReplicaPair(457, 103, 91, 987, 104, 206)), 81, mapping);
        ChangelogSwitchInfo job = new ChangelogSwitchInfo(7, 123, 11, 0, 3, Map.of(456L, 5L, 457L, 9L),
                new ChangelogConfig(), new ChangelogConfig(true, 86400, false))
                .withPlacement(placement).prepared().withFrozenCut(500, Map.of(456L, 6L, 457L, 9L));
        JsonObject json = new JsonObject();
        json.addProperty("activationVersion", 2);
        json.add("prepared", GsonUtils.GSON.toJsonTree(job));
        json.addProperty("periodId", 11);
        json.addProperty("startTso", 500);
        json.addProperty("baseIndexId", 81);
        json.addProperty("companionIndexId", 82);
        json.add("committed", GsonUtils.GSON.toJsonTree(Map.of(456L, 7L, 457L, 9L)));
        json.add("lastCommits", GsonUtils.GSON.toJsonTree(Map.of(456L, 510L)));
        json.add("continuousThrough", GsonUtils.GSON.toJsonTree(Map.of(201L, 7L, 203L, 7L, 205L, 9L)));
        return json;
    }

    private ActivationRecord decode(JsonObject image) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Text.writeString(new DataOutputStream(bytes), image.toString());
        return ActivationRecord.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    private ChangelogPublish project(ActivationRecord record) throws AnalysisException {
        return ChangelogPublish.load((db, table, job) -> record, 7, 123, 11);
    }

    @Test
    void projectsBothWatermarksAndOriginalReplicaIdentity() throws Exception {
        ActivationRecord record = decode(image(encode(template(457, 9))));
        ChangelogPublish publish = ChangelogPublish.load((db, table, job) -> {
            Assertions.assertEquals(7, db);
            Assertions.assertEquals(123, table);
            Assertions.assertEquals(11, job);
            return record;
        }, 7, 123, 11);
        Assertions.assertEquals(2, publish.version);
        Assertions.assertEquals(7, publish.dbId);
        Assertions.assertEquals(123, publish.tableId);
        Assertions.assertEquals(11, publish.jobId);
        Assertions.assertEquals(0, publish.sourcePeriodId);
        Assertions.assertEquals(500, publish.startTso);
        Assertions.assertEquals(81, publish.baseIndexId);
        Assertions.assertEquals(82, publish.companionIndexId);
        Assertions.assertEquals(new ChangelogPublish.Range(6, 7, OptionalLong.of(510)), publish.partitions.get(456L));
        Assertions.assertEquals(new ChangelogPublish.Range(9, 9, OptionalLong.empty()), publish.partitions.get(457L));
        Assertions.assertEquals(Set.of(201L, 203L, 205L), publish.baseReplicas.keySet());
        ChangelogPublish.Replica replica = publish.baseReplicas.get(203L);
        Assertions.assertEquals(456, replica.partitionId);
        Assertions.assertEquals(92, replica.backendId);
        Assertions.assertEquals(0, replica.baseSchemaHash);
        Assertions.assertEquals(7, replica.continuousThrough);
        Assertions.assertEquals(9, publish.baseReplicas.get(205L).continuousThrough);
        TChangelogPairRequest pair = replica.prepared();
        Assertions.assertEquals(TChangelogPairAction.PREPARE, pair.getAction());
        Assertions.assertEquals(11, pair.getJobId());
        Assertions.assertEquals(11, pair.getPeriodId());
        Assertions.assertEquals(203, pair.getBaseReplicaId());
        Assertions.assertEquals(988, pair.getPathHash());
        Assertions.assertTrue(pair.getCompanion().isSetBaseSchemaHash());
        Assertions.assertEquals(101, pair.getCompanion().getBaseTabletId());
        Assertions.assertEquals(102, pair.getCompanion().getTabletId());
        Assertions.assertEquals(204, pair.getCompanion().getReplicaId());
        Assertions.assertEquals(4444, pair.getCompanion().getTabletSchema().getSchemaHash());
        Assertions.assertEquals(5, pair.getCompanion().getVersion());
        Assertions.assertFalse(pair.isSetCatchUpVersion());
        Assertions.assertEquals(pair.setAction(TChangelogPairAction.PUBLISH), publish.request(203, 92));
        Assertions.assertEquals(202, publish.request(201, 91).getCompanion().getReplicaId());
        Assertions.assertEquals(104, publish.request(205, 91).getCompanion().getTabletId());
    }

    @Test
    void lostReplyAndMutableThriftCannotChangeReplay() throws Exception {
        ActivationRecord record = decode(image(encode(template(457, 9))));
        ChangelogPublish publish = project(record);
        TChangelogPairRequest first = publish.request(201, 91);
        first.setPathHash(0).setPeriodId(12).setCatchUpVersion(99);
        first.getCompanion().setVersion(99).getTabletSchema().getColumns().clear();
        publish.baseReplicas.get(201L).prepared().getCompanion().setBaseTabletId(999);
        publish.mapping().getEntries().clear();
        Assertions.assertEquals(8, publish.mapping().getEntries().get(0).getCurrentColumnUniqueId());
        Assertions.assertThrows(UnsupportedOperationException.class, publish.partitions::clear);
        Assertions.assertThrows(UnsupportedOperationException.class, publish.baseReplicas::clear);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        record.write(new DataOutputStream(bytes));
        ChangelogPublish replay = project(ActivationRecord.read(
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))));
        Assertions.assertEquals(500, replay.startTso);
        Assertions.assertEquals(publish.partitions, replay.partitions);
        Assertions.assertEquals(1, replay.request(201, 91).getCompanion().getTabletSchema().getColumnsSize());
        Assertions.assertEquals(replay.request(201, 91), publish.request(201, 91));
        Assertions.assertEquals(replay.request(203, 92), publish.request(203, 92));
    }

    @Test
    void rejectsMissingOrUnrelatedAuthorityAndWrongBackend() throws Exception {
        ActivationRecord record = decode(image(encode(template(457, 9))));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.load(null, 7, 123, 11));
        Assertions.assertThrows(AnalysisException.class, () -> project(null));
        ChangelogPublish.AppliedLookup lookup = (db, table, job) -> record;
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.load(lookup, 8, 123, 11));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.load(lookup, 7, 124, 11));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.load(lookup, 7, 123, 12));
        ChangelogPublish publish = project(record);
        Assertions.assertThrows(AnalysisException.class, () -> publish.request(201, 92));
        Assertions.assertThrows(AnalysisException.class, () -> publish.request(202, 91));
    }

    @Test
    void badQuietPartitionBlocksTheWholeProjection() throws Exception {
        for (String quiet : List.of("not-base64", encode(template(456, 9)), encode(template(457, 10)),
                encode(template(457, 9).setInRestoreMode(true)), encode(template(457, 9).setIsEcoMode(true)),
                encode(template(457, 9).setBaseTabletId(103)))) {
            ActivationRecord record = decode(image(quiet));
            Assertions.assertThrows(AnalysisException.class, () -> project(record));
        }
        TCreateTabletReq missing = template(457, 9);
        missing.unsetBaseSchemaHash();
        ActivationRecord record = decode(image(encode(missing)));
        Assertions.assertThrows(AnalysisException.class, () -> project(record));
        TCreateTabletReq empty = template(457, 9);
        empty.getTabletSchema().getColumns().clear();
        ActivationRecord noColumns = decode(image(encode(empty)));
        Assertions.assertThrows(AnalysisException.class, () -> project(noColumns));
    }

    @Test
    void decoderRejectsMissingCoverageAndFabricatedLastEvent() throws Exception {
        JsonObject json = image(encode(template(457, 9)));
        json.getAsJsonObject("continuousThrough").remove("203");
        Assertions.assertThrows(IOException.class, () -> decode(json));
        JsonObject quiet = image(encode(template(457, 9)));
        quiet.getAsJsonObject("lastCommits").addProperty("457", 510);
        Assertions.assertThrows(IOException.class, () -> decode(quiet));
    }

    // No BackendService, client pool or real RPC is used. The independent
    // record is decoded separately from the installed catalog object.
    private final class Fixture implements ChangelogPublish.VerifiedTransport {
        final JsonObject journal;
        final ActivationRecord installed;
        ActivationRecord proof;
        final Env env = Mockito.mock(Env.class);
        final Database db = Mockito.mock(Database.class);
        final OlapTable table = Mockito.mock(OlapTable.class);
        final SystemInfoService nodes = Mockito.mock(SystemInfoService.class);
        final Backend first = backend(91, 987);
        final Backend second = backend(92, 988);
        final Map<Long, Integer> sends = new HashMap<>();
        final Map<Long, TChangelogPairRequest> durable = new HashMap<>();
        int lookups;
        int calls;
        Runnable duringLookup = () -> { };
        Runnable duringPublish = () -> { };
        long lose;
        boolean mutate;
        boolean reject;
        boolean badEndpoint;
        boolean badEpoch;
        boolean staleProof;
        boolean wrongProcess;
        boolean unavailable;
        long noReply;

        Fixture() throws Exception {
            journal = image(encode(template(457, 9)));
            installed = decode(journal);
            proof = decode(journal);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(catalog.getDbNullable(7L)).thenReturn(db);
            Mockito.when(db.getTableNullable(123L)).thenReturn(table);
            Mockito.when(table.getId()).thenReturn(123L);
            Mockito.when(table.captureChangelogActivation(11)).thenReturn(installed.getDecision());
            Mockito.when(env.isMaster()).thenReturn(true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.getEpoch()).thenReturn(31L);
            Mockito.when(env.getClusterInfo()).thenReturn(nodes);
            Mockito.when(nodes.getBackend(91L)).thenReturn(first);
            Mockito.when(nodes.getBackend(92L)).thenReturn(second);
        }

        private Backend backend(long id, long path) {
            Backend be = Mockito.mock(Backend.class);
            Mockito.when(be.getId()).thenReturn(id);
            Mockito.when(be.getHost()).thenReturn("be-" + id);
            Mockito.when(be.getBePort()).thenReturn(9060);
            Mockito.when(be.getProcessEpoch()).thenReturn(5001L);
            Mockito.when(be.isScheduleAvailable()).thenReturn(true);
            Mockito.when(be.supportsOnlineChangelog()).thenReturn(true);
            DiskInfo disk = new DiskInfo("/store");
            disk.setPathHash(path);
            Mockito.when(be.getDisks()).thenReturn(ImmutableMap.of("/store", disk));
            return be;
        }

        ChangelogPublish.Retry begin() throws AnalysisException {
            return ChangelogPublish.retryFromCatalog(env, 7, 123, 11);
        }

        @Override
        public Authorization lookup(Endpoint endpoint, long epoch, long dbId, long tableId, long jobId)
                throws TException {
            Assertions.assertEquals(7, dbId);
            Assertions.assertEquals(123, tableId);
            Assertions.assertEquals(11, jobId);
            Assertions.assertEquals(env.getEpoch(), epoch);
            lookups++;
            duringLookup.run();
            if (unavailable) {
                throw new TException("Independent lookup timed out");
            }
            Endpoint source = wrongProcess ? new Endpoint(endpoint.backendId(), endpoint.host(), endpoint.port(),
                    endpoint.processEpoch() - 1, endpoint.pathHash(), endpoint.root()) : endpoint;
            return new Authorization(source, staleProof ? epoch - 1 : epoch, proof);
        }

        @Override
        public Reply publish(Endpoint endpoint, long epoch, TChangelogPairRequest request) throws TException {
            Assertions.assertEquals(env.getEpoch(), epoch);
            Assertions.assertEquals(TChangelogPairAction.PUBLISH, request.getAction());
            Assertions.assertFalse(request.isSetCatchUpVersion());
            Assertions.assertEquals(endpoint.pathHash(), request.getPathHash());
            long id = request.getBaseReplicaId();
            Assertions.assertEquals(id == 203 ? 92 : 91, endpoint.backendId());
            Assertions.assertEquals(id == 205 ? 9 : 5, request.getCompanion().getVersion());
            calls++;
            sends.merge(id, 1, Integer::sum);
            duringPublish.run();
            if (reject) {
                return new Reply(endpoint, epoch, request, new TStatus(TStatusCode.NOT_IMPLEMENTED_ERROR));
            }
            TChangelogPairRequest previous = durable.putIfAbsent(id, request.deepCopy());
            if (previous != null) {
                Assertions.assertEquals(previous, request);
            }
            if (noReply == id) {
                return null;
            }
            if (lose == id) {
                throw new TException("Reply lost after durable install");
            }
            if (mutate) {
                request.getCompanion().setVersion(99);
            }
            return new Reply(badEndpoint ? null : endpoint, badEpoch ? epoch - 1 : epoch, request,
                    new TStatus(TStatusCode.OK));
        }
    }

    @Test
    void lostReplyOnlyRetriesUnconfirmedReplicaEvenOnSharedBackend() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.lose = 201;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(Set.of(201L, 203L, 205L), f.durable.keySet());
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.lose = 0;
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Assertions.assertEquals(Map.of(201L, 3, 203L, 1, 205L, 1), f.sends);
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Assertions.assertEquals(5, f.calls);
        Assertions.assertEquals(5, f.lookups);
    }

    @Test
    void noMatchingIndependentDecisionNeverDispatches() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        Assertions.assertEquals(Progress.PENDING, retry.attempt(null));
        f.unavailable = true;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.unavailable = false;
        f.staleProof = true;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.staleProof = false;
        f.wrongProcess = true;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.wrongProcess = false;
        f.proof = null;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        JsonObject changed = f.journal.deepCopy();
        changed.getAsJsonObject("lastCommits").addProperty("456", 511);
        f.proof = decode(changed);
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(0, f.calls);
        f.proof = decode(f.journal);
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
    }

    @Test
    void wrongOrMutableRepliesDoNotConfirmAnyReplica() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.reject = true;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.reject = false;
        f.mutate = true;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.mutate = false;
        f.badEpoch = true;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.badEpoch = false;
        f.badEndpoint = true;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        f.badEndpoint = false;
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Assertions.assertEquals(15, f.calls);
    }

    @Test
    void termChangeDuringLookupStopsBeforePublishAndNewLeaderReplaysAll() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.duringLookup = () -> Mockito.when(f.env.getEpoch()).thenReturn(32L);
        Assertions.assertEquals(Progress.STALE, retry.attempt(f));
        Assertions.assertEquals(0, f.calls);
        f.duringLookup = () -> { };
        Assertions.assertEquals(Progress.STALE, retry.attempt(f));
        Assertions.assertEquals(Progress.COMPLETE, f.begin().attempt(f));
        Assertions.assertEquals(3, f.calls);
    }

    @Test
    void leadershipLossOnLastReplyCannotCompleteOrCarryReceiptsForward() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.duringPublish = () -> {
            if (f.calls == 3) {
                Mockito.when(f.env.isMaster()).thenReturn(false);
            }
        };
        Assertions.assertEquals(Progress.STALE, retry.attempt(f));
        Mockito.when(f.env.isMaster()).thenReturn(true);
        Mockito.when(f.env.getEpoch()).thenReturn(32L);
        Assertions.assertEquals(Progress.STALE, retry.attempt(f));
        Assertions.assertEquals(Progress.COMPLETE, f.begin().attempt(f));
        Assertions.assertEquals(Map.of(201L, 2, 203L, 2, 205L, 2), f.sends);
    }

    @Test
    void installedObjectReplacementInvalidatesRetryDespiteEqualContents() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.duringPublish = () -> Mockito.when(f.table.captureChangelogActivation(11))
                .thenReturn(f.proof.getDecision());
        Assertions.assertEquals(Progress.STALE, retry.attempt(f));
        Assertions.assertEquals(1, f.calls);
        Mockito.when(f.table.captureChangelogActivation(11)).thenReturn(null);
        Assertions.assertThrows(AnalysisException.class, f::begin);
    }

    @Test
    void earlierReceiptIsInvalidIfItsBackendRestartsOnLastCall() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.duringPublish = () -> {
            if (f.calls == 3) {
                Mockito.when(f.first.getProcessEpoch()).thenReturn(5002L);
            }
        };
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Assertions.assertEquals(Map.of(201L, 2, 203L, 1, 205L, 2), f.sends);
    }

    @Test
    void unavailableDiskAndRelocationDuringVerificationBlockOnlyAffectedPairs() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        Mockito.when(f.first.supportsOnlineChangelog()).thenReturn(false);
        f.duringLookup = () -> Mockito.when(f.second.getBePort()).thenReturn(9061);
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(0, f.calls);
        f.duringLookup = () -> { };
        Mockito.when(f.first.supportsOnlineChangelog()).thenReturn(true);
        f.first.getDisks().get("/store").setPathHash(999);
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(Map.of(203L, 1), f.sends);
        f.first.getDisks().get("/store").setPathHash(987);
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Mockito.when(f.second.getHost()).thenReturn("new-host");
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Assertions.assertEquals(Map.of(201L, 1, 203L, 2, 205L, 1), f.sends);
    }

    @Test
    void nullReplyStaysPendingAndNewTermDoesNotReusePriorSuccess() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.noReply = 205;
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(Map.of(201L, 1, 203L, 1, 205L, 2), f.sends);
        Mockito.when(f.env.getEpoch()).thenReturn(32L);
        f.noReply = 0;
        Assertions.assertEquals(Progress.STALE, retry.attempt(f));
        Assertions.assertEquals(4, f.calls);
        Assertions.assertEquals(Progress.COMPLETE, f.begin().attempt(f));
        Assertions.assertEquals(Map.of(201L, 2, 203L, 2, 205L, 3), f.sends);
    }

    @Test
    void diskOutageRevokesPublishedPairs() throws Exception {
        Fixture f = new Fixture();
        var disk = f.first.getDisks().get("/store");
        checkDiskTransition(f, () -> {
            disk.setState(DiskInfo.DiskState.OFFLINE);
            disk.setState(DiskInfo.DiskState.ONLINE);
        });
    }

    @Test
    void restoredPathHashRevokesPublishedPairs() throws Exception {
        Fixture f = new Fixture();
        var disk = f.first.getDisks().get("/store");
        checkDiskTransition(f, () -> {
            disk.setPathHash(999);
            disk.setPathHash(987);
        });
    }

    @Test
    void replacementDiskRevokesPublishedPairs() throws Exception {
        Fixture f = new Fixture();
        var replacement = new DiskInfo("/store");
        replacement.setPathHash(987);
        checkDiskTransition(f, () -> Mockito.when(f.first.getDisks()).thenReturn(
                ImmutableMap.of("/store", replacement)));
    }

    private void checkDiskTransition(Fixture f, Runnable transition) throws Exception {
        var retry = f.begin();
        f.duringPublish = () -> {
            if (f.calls == 3) {
                transition.run();
            }
        };
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        // Repeated reports of the same state do not invalidate the refreshed receipts.
        var disk = f.first.getDisks().get("/store");
        disk.setPathHash(987);
        disk.setState(DiskInfo.DiskState.ONLINE);
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Assertions.assertEquals(Map.of(201L, 2, 203L, 1, 205L, 2), f.sends);
    }

    @Test
    void diskUnavailableOrBackendProcessUnknownInvalidatesOldSuccess() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        DiskInfo disk = f.first.getDisks().get("/store");
        disk.setState(DiskInfo.DiskState.OFFLINE);
        Mockito.when(f.second.getProcessEpoch()).thenReturn(0L);
        Assertions.assertEquals(Progress.PENDING, retry.attempt(f));
        Assertions.assertEquals(3, f.calls);
        disk.setState(DiskInfo.DiskState.ONLINE);
        Mockito.when(f.second.getProcessEpoch()).thenReturn(5002L);
        Assertions.assertEquals(Progress.COMPLETE, retry.attempt(f));
        Assertions.assertEquals(6, f.calls);
    }

    @Test
    void tableRemovalDuringLookupCannotUseDetachedProjection() throws Exception {
        Fixture f = new Fixture();
        ChangelogPublish.Retry retry = f.begin();
        f.duringLookup = () -> Mockito.when(f.db.getTableNullable(123L)).thenReturn(null);
        Assertions.assertEquals(Progress.STALE, retry.attempt(f));
        Assertions.assertEquals(0, f.calls);
        Assertions.assertThrows(AnalysisException.class, f::begin);
    }

    @Test
    void independentLookupReturnsOnlyTheInstalledRecordWithoutDispatch() throws Exception {
        Fixture f = new Fixture();
        JsonObject other = f.journal.deepCopy();
        other.getAsJsonObject("lastCommits").addProperty("456", 511);
        f.proof = decode(other);
        Endpoint peer = new Endpoint(91, "be-91", 9060, 5001, 987, "/store");
        Authorization result = ChangelogPublish.lookupInstalled(f.env, peer, 31, 7, 123, 11);
        Assertions.assertEquals(peer, result.endpoint());
        Assertions.assertEquals(31, result.epoch());
        Assertions.assertNotSame(f.installed.getDecision(), result.record().getDecision());
        Assertions.assertTrue(f.installed.getDecision().sameActivation(result.record().getDecision()));
        Assertions.assertFalse(f.proof.getDecision().sameActivation(result.record().getDecision()));
        Assertions.assertEquals(Map.of(456L, 510L), result.record().getDecision().getLastCommits());
        Assertions.assertEquals(0, f.lookups);
        Assertions.assertEquals(0, f.calls);
        Mockito.when(f.table.captureChangelogActivation(11)).thenReturn(null);
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupInstalled(f.env, peer, 31, 7, 123, 11));
    }

    @Test
    void independentLookupRejectsForeignTermJobAndUnassignedOnlineDisk() throws Exception {
        Fixture f = new Fixture();
        Endpoint peer = new Endpoint(91, "be-91", 9060, 5001, 987, "/store");
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupInstalled(f.env, peer, 30, 7, 123, 11));
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupInstalled(f.env, peer, 31, 7, 123, 12));
        f.first.getDisks().get("/store").setPathHash(999);
        Endpoint unassigned = new Endpoint(91, "be-91", 9060, 5001, 999, "/store");
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupInstalled(f.env, unassigned, 31, 7, 123, 11));
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupInstalled(f.env, peer, 31, 7, 123, 11));
    }

    @Test
    void independentLookupRechecksProcessAndCatalogAfterEncoding() throws Exception {
        Fixture f = new Fixture();
        Endpoint peer = new Endpoint(92, "be-92", 9060, 5001, 988, "/store");
        Mockito.when(f.second.getProcessEpoch()).thenReturn(5001L, 5002L);
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupInstalled(f.env, peer, 31, 7, 123, 11));
        Mockito.when(f.second.getProcessEpoch()).thenReturn(5001L);
        Mockito.when(f.table.captureChangelogActivation(11)).thenReturn(
                f.installed.getDecision(), f.installed.getDecision(), f.proof.getDecision());
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupInstalled(f.env, peer, 31, 7, 123, 11));
        Assertions.assertEquals(0, f.calls);
    }

    @Test
    void installedReplicaWireCarriesOnlyItsOwnDurableScope() throws Exception {
        Fixture f = new Fixture();
        Endpoint peer = new Endpoint(91, "be-91", 9060, 5001, 987, "/store");
        var response = ChangelogPublish.lookupReplica(f.env, peer, 31, 7, 123, 11, 201);
        byte[] wire = new TSerializer(new TCompactProtocol.Factory()).serialize(response);
        response.setBaseTabletId(777);
        response.getMapping().clear();
        var value = new TChangelogReplicaActivation();
        new TDeserializer(new TCompactProtocol.Factory()).deserialize(value, wire);
        Assertions.assertEquals(ChangelogPublish.lookupReplica(f.env, peer, 31, 7, 123, 11, 201), value);
        Assertions.assertEquals(2, value.getActivationVersion());
        Assertions.assertEquals(31, value.getLeaderEpoch());
        Assertions.assertEquals(91, value.getBackendId());
        Assertions.assertEquals(5001, value.getProcessEpoch());
        Assertions.assertEquals(987, value.getPathHash());
        Assertions.assertEquals(7, value.getDbId());
        Assertions.assertEquals(123, value.getTableId());
        Assertions.assertEquals(11, value.getJobId());
        Assertions.assertTrue(value.isSetSourcePeriodId());
        Assertions.assertEquals(0, value.getSourcePeriodId());
        Assertions.assertEquals(500, value.getStartTso());
        Assertions.assertEquals(81, value.getBaseIndexId());
        Assertions.assertEquals(82, value.getCompanionIndexId());
        Assertions.assertEquals(201, value.getBaseReplicaId());
        Assertions.assertEquals(101, value.getBaseTabletId());
        Assertions.assertEquals(102, value.getCompanionTabletId());
        Assertions.assertEquals(202, value.getCompanionReplicaId());
        Assertions.assertEquals(456, value.getPartitionId());
        Assertions.assertTrue(value.isSetBaseSchemaHash());
        Assertions.assertEquals(0, value.getBaseSchemaHash());
        Assertions.assertEquals(4444, value.getCompanionSchemaHash());
        Assertions.assertEquals(5, value.getStartVersion());
        Assertions.assertEquals(1, value.getMapping().getEntriesSize());
        Assertions.assertEquals(6, value.getFrozen());
        Assertions.assertEquals(7, value.getCommitted());
        Assertions.assertEquals(7, value.getContinuousThrough());
        Assertions.assertEquals(510, value.getLastEventTso());
        var idle = ChangelogPublish.lookupReplica(f.env, peer, 31, 7, 123, 11, 205);
        Assertions.assertEquals(457, idle.getPartitionId());
        Assertions.assertEquals(9, idle.getCommitted());
        Assertions.assertEquals(9, idle.getFrozen());
        Assertions.assertFalse(idle.isSetLastEventTso());
        Assertions.assertEquals(0, f.calls);
    }

    @Test
    void replicaLookupCannotSubstituteAnotherBackendOrAnotherJob() throws Exception {
        Fixture f = new Fixture();
        Endpoint peer = new Endpoint(91, "be-91", 9060, 5001, 987, "/store");
        for (long id : List.of(0L, 203L, 999L)) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogPublish.lookupReplica(f.env, peer, 31, 7, 123, 11, id));
        }
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupReplica(f.env, peer, 30, 7, 123, 11, 201));
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupReplica(f.env, peer, 31, 7, 123, 12, 201));
        Endpoint other = new Endpoint(91, "be-91", 9060, 5002, 987, "/store");
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupReplica(f.env, other, 31, 7, 123, 11, 201));
        Assertions.assertEquals(0, f.calls);
    }

    @Test
    void replicaLookupRevalidatesInstalledIdentityAfterProjection() throws Exception {
        Fixture f = new Fixture();
        Endpoint peer = new Endpoint(91, "be-91", 9060, 5001, 987, "/store");
        Mockito.when(f.table.captureChangelogActivation(11))
                .thenReturn(f.installed.getDecision(), f.installed.getDecision(), null);
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPublish.lookupReplica(f.env, peer, 31, 7, 123, 11, 201));
        Assertions.assertEquals(0, f.calls);
    }

    private Fixture colocated() throws Exception {
        Fixture fixture = new Fixture();
        Mockito.when(fixture.first.getHost()).thenReturn("127.0.0.1");
        Mockito.when(fixture.second.getHost()).thenReturn("127.0.0.1");
        Mockito.when(fixture.second.getBePort()).thenReturn(9061);
        return fixture;
    }

    private static TChangelogReplicaLookup callback(Endpoint target, TChangelogPairRequest op) {
        return new TChangelogReplicaLookup().setDispatchId(op.getDispatchId().deepCopy())
                .setLeaderEpoch(op.getLeaderEpoch()).setBackendId(target.backendId())
                .setProcessEpoch(target.processEpoch()).setBaseReplicaId(op.getBaseReplicaId())
                .setPathHash(target.pathHash());
    }

    private static TChangelogReplicaActivation call(FrontendServiceImpl api, String host,
            TChangelogReplicaLookup request) throws TException {
        ThriftServerContext saved = ThriftServerEventProcessor.getConnectionContext();
        try {
            if (host == null) {
                ThriftServerEventProcessor.clearConnectionContext();
            } else {
                ThriftServerEventProcessor.setConnectionContext(new ThriftServerContext(
                        new TNetworkAddress(host, 40001)));
            }
            TBinaryProtocol ask = new TBinaryProtocol(new TMemoryBuffer(512));
            TBinaryProtocol answer = new TBinaryProtocol(new TMemoryBuffer(512));
            FrontendService.Client client = new FrontendService.Client(answer, ask);
            client.sendLookupChangelogReplica(request);
            new FrontendService.Processor<FrontendService.Iface>(api).process(ask, answer);
            return client.recvLookupChangelogReplica();
        } finally {
            if (saved == null) {
                ThriftServerEventProcessor.clearConnectionContext();
            } else {
                ThriftServerEventProcessor.setConnectionContext(saved);
            }
        }
    }

    @Test
    void thriftCallbackRequiresMatchingDispatchAndCurrentReplica() throws Exception {
        FrontendServiceImpl api = new FrontendServiceImpl(null);
        Fixture f = colocated();
        Set<Long> seen = new java.util.HashSet<>();
        Assertions.assertEquals(Progress.COMPLETE, f.begin().attemptRpc((target, op) -> {
            TChangelogReplicaLookup ask = callback(target, op);
            Assertions.assertFalse(call(api, null, ask).isSetActivationVersion());
            Assertions.assertFalse(call(api, "127.0.0.2", ask).isSetActivationVersion());
            for (TChangelogReplicaLookup._Fields field : TChangelogReplicaLookup._Fields.values()) {
                TChangelogReplicaLookup partial = ask.deepCopy();
                partial.setFieldValue(field, null);
                Assertions.assertFalse(call(api, target.host(), partial).isSetActivationVersion());
            }
            for (TChangelogReplicaLookup wrong : List.of(
                    ask.deepCopy().setLeaderEpoch(30), ask.deepCopy().setBackendId(183 - target.backendId()),
                    ask.deepCopy().setProcessEpoch(5000), ask.deepCopy().setPathHash(target.pathHash() + 1),
                    ask.deepCopy().setBaseReplicaId(op.getBaseReplicaId() == 201 ? 205 : 201))) {
                Assertions.assertFalse(call(api, target.host(), wrong).isSetActivationVersion());
            }
            TChangelogReplicaActivation reply = call(api, target.host(), ask);
            Assertions.assertTrue(reply.isSetActivationVersion());
            Assertions.assertEquals(11, reply.getJobId());
            Assertions.assertEquals(op.getBaseReplicaId(), reply.getBaseReplicaId());
            Assertions.assertEquals(target.backendId(), reply.getBackendId());
            Assertions.assertTrue(seen.add(reply.getBaseReplicaId()));
            Assertions.assertFalse(call(api, target.host(), ask).isSetActivationVersion());
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(3, seen.size());
    }

    @Test
    void bareOkLostReplyAndChangedRequestDoNotConfirmPublication() throws Exception {
        FrontendServiceImpl api = new FrontendServiceImpl(null);
        Fixture f = colocated();
        ChangelogPublish.Retry retry = f.begin();
        Map<Long, TChangelogReplicaLookup> lost = new HashMap<>();
        Assertions.assertEquals(Progress.PENDING, retry.attemptRpc((target, op) -> {
            lost.put(op.getBaseReplicaId(), callback(target, op));
            return new TStatus(TStatusCode.OK);
        }));
        for (var old : lost.values()) {
            Assertions.assertFalse(call(api, "127.0.0.1", old).isSetActivationVersion());
        }
        Assertions.assertEquals(Progress.PENDING, retry.attemptRpc((target, op) -> {
            TChangelogReplicaLookup ask = callback(target, op);
            var old = lost.put(op.getBaseReplicaId(), ask);
            Assertions.assertNotEquals(old.getDispatchId(), ask.getDispatchId());
            Assertions.assertFalse(call(api, target.host(), old).isSetActivationVersion());
            Assertions.assertTrue(call(api, target.host(), ask).isSetActivationVersion());
            if (op.getBaseReplicaId() == 201) {
                throw new TException("reply lost");
            }
            op.getCompanion().setVersion(99);
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(Progress.COMPLETE, retry.attemptRpc((target, op) -> {
            Assertions.assertNotNull(lost.remove(op.getBaseReplicaId()));
            Assertions.assertTrue(call(api, target.host(), callback(target, op)).isSetActivationVersion());
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertTrue(lost.isEmpty());
    }

    @Test
    void leadershipChangeDuringCallbackInvalidatesRetry() throws Exception {
        FrontendServiceImpl api = new FrontendServiceImpl(null);
        Fixture f = colocated();
        Assertions.assertEquals(Progress.STALE, f.begin().attemptRpc((target, op) -> {
            Mockito.when(f.env.getEpoch()).thenReturn(31L, 32L);
            Assertions.assertFalse(call(api, target.host(), callback(target, op)).isSetActivationVersion());
            return new TStatus(TStatusCode.OK);
        }));
    }

    @Test
    @SuppressWarnings("unchecked")
    void pooledDispatchRoundTripsThroughBothThriftProcessors() throws Exception {
        Fixture f = colocated();
        FrontendServiceImpl fe = new FrontendServiceImpl(null);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        Map<Long, Integer> received = new HashMap<>();
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenAnswer(borrow -> {
            TNetworkAddress address = borrow.getArgument(0);
            Assertions.assertEquals("127.0.0.1", address.getHostname());
            TBinaryProtocol send = new TBinaryProtocol(new TMemoryBuffer(1024));
            TBinaryProtocol receive = new TBinaryProtocol(new TMemoryBuffer(1024));
            BackendService.Iface be = Mockito.mock(BackendService.Iface.class);
            Mockito.when(be.switchChangelogPair(Mockito.any())).thenAnswer(rpc -> {
                TChangelogPairRequest op = rpc.getArgument(0);
                boolean second = op.getBaseReplicaId() == 203;
                Assertions.assertEquals(second ? 9061 : 9060, address.getPort());
                Assertions.assertEquals(TChangelogPairAction.PUBLISH, op.getAction());
                Assertions.assertFalse(op.isSetCatchUpVersion());
                Endpoint target = new Endpoint(second ? 92 : 91, address.getHostname(), address.getPort(),
                        5001, second ? 988 : 987, "/store");
                Assertions.assertEquals(7, op.getDispatchDbId());
                var proof = call(fe, target.host(), callback(target, op));
                Assertions.assertEquals(op.getDispatchDbId(), proof.getDbId());
                Assertions.assertEquals(op.getJobId(), proof.getJobId());
                Assertions.assertEquals(op.getBaseReplicaId(), proof.getBaseReplicaId());
                Assertions.assertEquals(op.getCompanion().getTabletId(), proof.getCompanionTabletId());
                int attempts = received.merge(op.getBaseReplicaId(), 1, Integer::sum);
                return new TStatus(second && attempts == 1 ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK);
            });
            return new BackendService.Client(receive, send) {
                @Override
                public TStatus switchChangelogPair(TChangelogPairRequest op) throws TException {
                    sendSwitchChangelogPair(op);
                    new BackendService.Processor<BackendService.Iface>(be).process(send, receive);
                    return recvSwitchChangelogPair();
                }
            };
        });
        var retry = f.begin();
        Assertions.assertEquals(Progress.PENDING, retry.attemptBackend(pool));
        Assertions.assertEquals(Progress.COMPLETE, retry.attemptBackend(pool));
        Assertions.assertEquals(Progress.COMPLETE, retry.attemptBackend(pool));
        Assertions.assertEquals(Map.of(201L, 1, 203L, 2, 205L, 1), received);
        Mockito.verify(pool, Mockito.times(4)).returnObject(Mockito.any(), Mockito.any());
        Mockito.verify(pool, Mockito.never()).invalidateObject(Mockito.any(), Mockito.any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void backendRestartDuringBorrowDiscardsStaleClient() throws Exception {
        Fixture f = colocated();
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenAnswer(borrow -> {
            TNetworkAddress dest = borrow.getArgument(0);
            if (dest.getPort() != 9061) {
                throw new TException("endpoint not connected");
            }
            Mockito.when(f.second.getProcessEpoch()).thenReturn(5002L);
            return client;
        });
        Assertions.assertEquals(Progress.PENDING, f.begin().attemptBackend(pool));
        Mockito.verifyNoInteractions(client);
        Mockito.verify(pool).invalidateObject(new TNetworkAddress("127.0.0.1", 9061), client);
        Mockito.verify(pool, Mockito.never()).returnObject(Mockito.any(), Mockito.any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void leadershipChangeAfterLookupDiscardsPooledAck() throws Exception {
        Fixture f = colocated();
        FrontendServiceImpl fe = new FrontendServiceImpl(null);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(rpc -> {
            TChangelogPairRequest op = rpc.getArgument(0);
            boolean second = op.getBaseReplicaId() == 203;
            Endpoint target = new Endpoint(second ? 92 : 91, "127.0.0.1", second ? 9061 : 9060,
                    5001, op.getPathHash(), "/store");
            Assertions.assertTrue(call(fe, target.host(), callback(target, op)).isSetActivationVersion());
            Mockito.when(f.env.getEpoch()).thenReturn(32L);
            return new TStatus(TStatusCode.OK);
        });
        var retry = f.begin();
        Assertions.assertEquals(Progress.STALE, retry.attemptBackend(pool));
        Assertions.assertEquals(Progress.STALE, retry.attemptBackend(pool));
        Mockito.verify(pool).invalidateObject(Mockito.any(), Mockito.eq(client));
        Mockito.verify(pool, Mockito.never()).returnObject(Mockito.any(), Mockito.any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void dispatchFieldsCannotReachPreparationOrCancellation() throws Exception {
        Fixture f = colocated();
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var sender = ChangelogPreparation.client(f.env, pool);
        for (var action : List.of(TChangelogPairAction.PREPARE, TChangelogPairAction.CANCEL,
                TChangelogPairAction.CATCH_UP, TChangelogPairAction.PUBLISH)) {
            var req = new TChangelogPairRequest().setAction(action).setPathHash(987).setLeaderEpoch(31);
            Assertions.assertThrows(TException.class, () -> sender.send(91, req));
            Assertions.assertThrows(TException.class, () -> sender.cancel(91, req));
            req.unsetLeaderEpoch();
            req.setDispatchDbId(7);
            Assertions.assertThrows(TException.class, () -> sender.send(91, req));
            Assertions.assertThrows(TException.class, () -> sender.cancel(91, req));
        }
        Mockito.verifyNoInteractions(pool);
    }

    private Fixture recovered() throws Exception {
        Fixture f = colocated();
        Mockito.when(f.env.getRecycleBin()).thenReturn(new org.apache.doris.catalog.CatalogRecycleBin());
        Mockito.when(f.env.getInternalCatalog().getDbIds()).thenReturn(List.of(7L));
        Mockito.when(f.db.getTables()).thenReturn(List.of(f.table));
        Mockito.when(f.table.hasChangelogSwitchHistory()).thenReturn(true);
        Mockito.when(f.table.getChangelogPeriodId()).thenReturn(11L);
        Mockito.when(f.table.tryReadLock(0, java.util.concurrent.TimeUnit.MILLISECONDS)).thenReturn(true);
        return f;
    }

    private Runnable visit(ChangelogPreparation.Recovery owner, Fixture f) {
        return () -> owner.schedule(f.env, Runnable::run,
                (be, op) -> Assertions.fail("An installed job cannot send preparation requests"));
    }

    @Test
    void failedClientReturnDoesNotStarveOtherPublishedReplicas() throws Exception {
        checkFailedReturn(false);
    }

    @Test
    void failedClientReturnAcrossTermsDiscardsEveryReceipt() throws Exception {
        checkFailedReturn(true);
    }

    @SuppressWarnings("unchecked")
    private void checkFailedReturn(boolean changeLeader) throws Exception {
        Fixture f = recovered();
        FrontendServiceImpl fe = new FrontendServiceImpl(null);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        List<Long> calls = new java.util.ArrayList<>();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(rpc -> {
            TChangelogPairRequest op = rpc.getArgument(0);
            boolean second = op.getBaseReplicaId() == 203;
            Endpoint target = new Endpoint(second ? 92 : 91, "127.0.0.1", second ? 9061 : 9060,
                    (second ? f.second : f.first).getProcessEpoch(), op.getPathHash(), "/store");
            Assertions.assertEquals(f.env.getEpoch(), op.getLeaderEpoch());
            Assertions.assertTrue(call(fe, target.host(), callback(target, op)).isSetActivationVersion());
            calls.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Mockito.doAnswer(invocation -> {
            // Fail after the callback and durable acknowledgement of the second RPC,
            // independent of the map's iteration order.
            if (calls.size() == 2) {
                if (changeLeader) {
                    Mockito.when(f.env.getEpoch()).thenReturn(32L);
                }
                throw new IllegalStateException("client already returned");
            }
            return null;
        }).when(pool).returnObject(Mockito.any(TNetworkAddress.class), Mockito.eq(client));
        Runnable tick = visit(new ChangelogPreparation.Recovery(() -> pool), f);
        tick.run();
        int firstPass = calls.size();
        long outstanding = calls.get(1);
        tick.run();
        tick.run();
        if (changeLeader) {
            Assertions.assertEquals(2, firstPass);
            Assertions.assertEquals(5, calls.size());
            Assertions.assertEquals(Set.of(201L, 203L, 205L), Set.copyOf(calls.subList(2, 5)));
        } else {
            Assertions.assertEquals(3, firstPass);
            Assertions.assertEquals(Set.of(201L, 203L, 205L), Set.copyOf(calls.subList(0, 3)));
            Assertions.assertEquals(List.of(outstanding), calls.subList(3, calls.size()));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void recoveryRediscoversPublishedJobAndRetriesOnlyLostOrRestartedReplicas() throws Exception {
        Fixture f = recovered();
        FrontendServiceImpl fe = new FrontendServiceImpl(null);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        Map<Long, Integer> calls = new HashMap<>();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(rpc -> {
            TChangelogPairRequest op = rpc.getArgument(0);
            boolean second = op.getBaseReplicaId() == 203;
            Endpoint target = new Endpoint(second ? 92 : 91, "127.0.0.1", second ? 9061 : 9060,
                    (second ? f.second : f.first).getProcessEpoch(), op.getPathHash(), "/store");
            Assertions.assertEquals(f.env.getEpoch(), op.getLeaderEpoch());
            Assertions.assertTrue(call(fe, target.host(), callback(target, op)).isSetActivationVersion());
            if (calls.merge(op.getBaseReplicaId(), 1, Integer::sum) == 1 && second) {
                throw new TException("lost durable reply");
            }
            return new TStatus(TStatusCode.OK);
        });
        var owner = new ChangelogPreparation.Recovery(() -> pool);
        Runnable tick = visit(owner, f);
        tick.run();
        Assertions.assertEquals(Map.of(201L, 1, 203L, 1, 205L, 1), calls);
        tick.run();
        tick.run();
        Assertions.assertEquals(Map.of(201L, 1, 203L, 2, 205L, 1), calls);
        Mockito.when(f.first.getProcessEpoch()).thenReturn(5002L);
        tick.run();
        Assertions.assertEquals(Map.of(201L, 2, 203L, 2, 205L, 2), calls);
        Mockito.when(f.env.isMaster()).thenReturn(false);
        tick.run();
        Assertions.assertEquals(Map.of(201L, 2, 203L, 2, 205L, 2), calls);
        Mockito.when(f.env.isMaster()).thenReturn(true);
        Mockito.when(f.env.getEpoch()).thenReturn(32L);
        tick.run();
        tick.run();
        Assertions.assertEquals(Map.of(201L, 3, 203L, 3, 205L, 3), calls);
        Mockito.when(f.table.getChangelogPeriodId()).thenReturn(0L);
        Mockito.when(f.table.hasChangelogSwitchHistory()).thenReturn(false);
        Mockito.when(f.first.getProcessEpoch()).thenReturn(5003L);
        tick.run();
        tick.run();
        Assertions.assertEquals(Map.of(201L, 3, 203L, 3, 205L, 3), calls);
        Mockito.verify(pool).invalidateObject(Mockito.any(), Mockito.eq(client));
    }

    @Test
    @SuppressWarnings("unchecked")
    void recoveryDefersBusyOrPendingTableAndNeverPublishesFromDetachedState() throws Exception {
        Fixture f = recovered();
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenThrow(new TException("offline"));
        Runnable tick = visit(new ChangelogPreparation.Recovery(() -> pool), f);
        Mockito.when(f.table.tryReadLock(0, java.util.concurrent.TimeUnit.MILLISECONDS)).thenReturn(false);
        tick.run();
        Mockito.when(f.table.tryReadLock(0, java.util.concurrent.TimeUnit.MILLISECONDS)).thenReturn(true);
        Mockito.when(f.table.hasPendingChangelogIntent()).thenReturn(true);
        tick.run();
        Mockito.verifyNoInteractions(pool);
        Mockito.when(f.table.hasPendingChangelogIntent()).thenReturn(false);
        tick.run();
        Mockito.verify(pool, Mockito.times(3)).borrowObject(Mockito.any(TNetworkAddress.class));
        Mockito.when(f.db.getTableNullable(123L)).thenReturn(null);
        tick.run();
        Mockito.when(f.db.getTableNullable(123L)).thenReturn(f.table);
        Mockito.when(f.table.captureChangelogActivation(11)).thenReturn(null);
        tick.run();
        Mockito.verifyNoMoreInteractions(pool);
    }
}
