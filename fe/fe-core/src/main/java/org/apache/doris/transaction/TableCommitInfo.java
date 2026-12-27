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

package org.apache.doris.transaction;

import org.apache.doris.thrift.TPartitionVersionInfo;

import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TableCommitInfo {
    private static final Logger LOG = LogManager.getLogger(TableCommitInfo.class);

    @SerializedName(value = "tableId")
    private long tableId;
    @SerializedName(value = "idToPartitionCommitInfo")
    private Map<Long, PartitionCommitInfo> idToPartitionCommitInfo;
    @SerializedName(value = "version")
    private long version;
    @SerializedName(value = "versionTime")
    private long versionTime;
    @SerializedName(value = "ctso", alternate = {"commitTSO"})
    private long commitTSO = -1;

    // Only written during online enable. An older journal has no such proof.
    @SerializedName("baseOnlyJob")
    private Long baseOnlyJob;

    // An optional time for the private companion only. Ordinary version publication
    // and replay must still carry the original base rowset timestamp (-1).
    @SerializedName("stagedCommitTso")
    private Long stagedCommitTso;

    void stageCommitTime(long tso) {
        if (getBaseOnlyJob() > 0 && tso > 0) {
            stagedCommitTso = tso;
        }
    }

    long getStagedCommitTso() {
        return getBaseOnlyJob() > 0 && stagedCommitTso != null ? stagedCommitTso : -1;
    }

    void markBaseOnly(long jobId) {
        if (baseOnlyJob == null || baseOnlyJob != jobId) {
            stagedCommitTso = null;
        }
        baseOnlyJob = jobId > 0 ? jobId : null;
    }

    long getBaseOnlyJob() {
        return baseOnlyJob == null || commitTSO != -1 ? 0 : baseOnlyJob;
    }

    private transient Runnable invalidateStagedRange;

    // Detach any mutable aliases from before publication. Retain every serialized
    // field, including the raw optional markers that the public getters filter.
    TableCommitInfo copyForStagedRange(Runnable invalidation) {
        var copy = new TableCommitInfo(tableId);
        copy.version = version;
        copy.versionTime = versionTime;
        copy.commitTSO = commitTSO;
        copy.baseOnlyJob = baseOnlyJob;
        copy.stagedCommitTso = stagedCommitTso;
        idToPartitionCommitInfo.forEach((id, info) ->
                copy.idToPartitionCommitInfo.put(id, info.copyForStagedRange(invalidation)));
        copy.invalidateStagedRange = invalidation;
        return copy;
    }

    public TableCommitInfo() {

    }

    public TableCommitInfo(long tableId) {
        this.tableId = tableId;
        idToPartitionCommitInfo = Maps.newHashMap();
    }

    public long getTableId() {
        return tableId;
    }

    public Map<Long, PartitionCommitInfo> getIdToPartitionCommitInfo() {
        return invalidateStagedRange == null ? idToPartitionCommitInfo
                : Collections.unmodifiableMap(idToPartitionCommitInfo);
    }

    public void addPartitionCommitInfo(PartitionCommitInfo info) {
        if (invalidateStagedRange != null) {
            invalidateStagedRange.run();
        }
        this.idToPartitionCommitInfo.put(info.getPartitionId(), info);
    }

    public PartitionCommitInfo getPartitionCommitInfo(long partitionId) {
        return this.idToPartitionCommitInfo.get(partitionId);
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public long getVersionTime() {
        return versionTime;
    }

    public void setVersionTime(long versionTime) {
        this.versionTime = versionTime;
    }

    public long getCommitTSO() {
        return commitTSO;
    }

    public void setCommitTSO(long commitTSO) {
        if (invalidateStagedRange != null) {
            invalidateStagedRange.run();
        }
        this.commitTSO = commitTSO;
    }

    public List<TPartitionVersionInfo> generateTPartitionVersionInfos() {
        return idToPartitionCommitInfo
                .values().stream()
                .map(commitInfo -> {
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("try to publish version info partitionid [{}], version [{}]",
                                commitInfo.getPartitionId(), commitInfo.getVersion());
                    }
                    TPartitionVersionInfo info = new TPartitionVersionInfo(commitInfo.getPartitionId(),
                            commitInfo.getVersion(), 0L);
                    info.setCommitTso(commitTSO);
                    return info;
                }).collect(Collectors.toList());
    }

    @Override
    public String toString() {
        return new StringBuilder("TableCommitInfo{tableId=").append(tableId)
                .append(", idToPartitionCommitInfo=").append(idToPartitionCommitInfo)
                .append(", version=").append(version).append(", versionTime=").append(versionTime)
                .append(", commitTSO=").append(commitTSO)
                .append('}').toString();
    }
}
