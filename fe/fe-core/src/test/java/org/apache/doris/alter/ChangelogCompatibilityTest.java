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

import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

class ChangelogCompatibilityTest {
    private static final Map<String, String> ENABLE = Map.of("changelog.enable", "true");
    private static final Map<String, String> WITH_HISTORY = Map.of(
            "changelog.enable", "true", "changelog.need_historical_value", "true");

    private final Database db = Mockito.mock(Database.class);
    private final OlapTable table = Mockito.mock(OlapTable.class);
    private final ChangelogConfig current = new ChangelogConfig();
    private final BinlogConfig dbBinlog = new BinlogConfig();
    private final BinlogConfig tableBinlog = new BinlogConfig();

    @BeforeEach
    void setUp() {
        Mockito.when(db.getBinlogConfig()).thenReturn(dbBinlog);
        Mockito.when(table.getBinlogConfig()).thenReturn(tableBinlog);
        Mockito.when(table.getChangelogConfig()).thenReturn(current);
        Mockito.when(table.getState()).thenReturn(OlapTable.OlapTableState.NORMAL);
        Mockito.when(table.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        Mockito.when(table.getEnableLightSchemaChange()).thenReturn(true);
    }

    private void check(Map<String, String> properties) throws AnalysisException {
        ChangelogAlterPlan.analyze("t", current, properties).validateTable(db, table);
    }

    private void reject(Map<String, String> properties, String reason) {
        ChangelogConfig before = new ChangelogConfig(current);
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> new SchemaChangeHandler().updateChangelogConfig(db, table,
                        List.of(new ModifyTablePropertiesOp(properties))));
        Assertions.assertTrue(error.getMessage().contains(reason), error.getMessage());
        Assertions.assertEquals(before, current);
        Mockito.verify(table, Mockito.never()).setChangelogConfig(Mockito.any());
        Mockito.verify(table, Mockito.never()).writeLock();
    }

    @Test
    void keyModelsAndBeforeImages() throws AnalysisException {
        check(ENABLE);
        reject(WITH_HISTORY, "historical value");
        Mockito.when(table.getKeysType()).thenReturn(KeysType.AGG_KEYS);
        reject(ENABLE, "Only duplicate and mow");
        Mockito.when(table.getKeysType()).thenReturn(KeysType.UNIQUE_KEYS);
        reject(ENABLE, "Only duplicate and mow");
        Mockito.when(table.getEnableUniqueKeyMergeOnWrite()).thenReturn(true);
        check(WITH_HISTORY);
        Mockito.when(table.isUniqKeyMergeOnWriteWithClusterKeys()).thenReturn(true);
        reject(WITH_HISTORY, "cluster keys");
    }

    @Test
    void incompatibleColumns() {
        Column column = Mockito.mock(Column.class);
        Mockito.when(table.getBaseSchema(true)).thenReturn(List.of(column));
        Mockito.when(column.isAutoInc()).thenReturn(true);
        reject(ENABLE, "auto-inc");
        Mockito.when(column.isAutoInc()).thenReturn(false);
        Type type = Mockito.mock(Type.class);
        Mockito.when(column.getType()).thenReturn(type);
        Mockito.when(type.isVariantType()).thenReturn(true);
        Mockito.when(column.getVariantEnableNestedGroup()).thenReturn(true);
        reject(ENABLE, "nested group");
    }

    @Test
    void ccrAndTemporaryTable() {
        dbBinlog.setEnable(true);
        reject(ENABLE, "CCR");
        dbBinlog.setEnable(false);
        tableBinlog.setEnable(true);
        reject(ENABLE, "CCR");
        tableBinlog.setEnable(false);
        Mockito.when(table.isTemporary()).thenReturn(true);
        reject(ENABLE, "temporary table");
    }

    @Test
    void conflictingChangesAndUnsupportedLayouts() {
        Mockito.when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
        reject(ENABLE, "another schema");
        Mockito.when(table.getState()).thenReturn(OlapTable.OlapTableState.NORMAL);
        Partition temp = Mockito.mock(Partition.class);
        Mockito.when(table.getAllTempPartitions()).thenReturn(List.of(temp));
        reject(ENABLE, "partition change");
        Mockito.when(table.getAllTempPartitions()).thenReturn(List.of());
        Mockito.when(table.getEnableLightSchemaChange()).thenReturn(false);
        reject(ENABLE, "light_schema_change");
        Mockito.when(table.getEnableLightSchemaChange()).thenReturn(true);
        MaterializedIndexMeta index = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(table.getIndexIdToMeta()).thenReturn(Map.of(1L, index, 2L, index));
        reject(ENABLE, "rollup");
    }

    @Test
    void noOpAndDuplicateClauses() throws UserException {
        SchemaChangeHandler handler = new SchemaChangeHandler();
        ModifyTablePropertiesOp off = new ModifyTablePropertiesOp(Map.of("changelog.enable", "false"));
        Assertions.assertTrue(handler.updateChangelogConfig(db, table, List.of(off)));
        Assertions.assertThrows(DdlException.class, () -> handler.updateChangelogConfig(db, table,
                List.of(off, new ModifyTablePropertiesOp(ENABLE))));
        Mockito.verify(table, Mockito.never()).setChangelogConfig(Mockito.any());
        Mockito.verify(table, Mockito.times(1)).readUnlock();
    }
}
