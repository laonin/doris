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

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.io.Text;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationRecord;
import org.apache.doris.persist.ChangelogSwitchInfo.Placement;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.thrift.TKeysType;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTabletRole;
import org.apache.doris.thrift.TTabletSchema;
import org.apache.doris.transaction.ChangelogWriteMapping;

import com.google.gson.JsonObject;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;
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
    void aBadQuietPartitionBlocksTheWholeProjection() throws Exception {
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
}
