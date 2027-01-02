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

package org.apache.doris.mtmv.ivm.window;

import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.TreeMap;

/** A stable fingerprint of the catalog layout and recording boundary. */
public final class WindowSourceIdentity {
    private static final String DOMAIN = "DORIS-WINDOW-SOURCE-IDENTITY-V1";

    private WindowSourceIdentity() {
    }

    /**
     * Hash a big-endian, domain-separated layout. Names use the length-prefixed modified UTF-8
     * encoding of DataOutputStream. Partition and tablet IDs are ordered numerically, and
     * the index IDs remain in role order. Process-local proofs and visible versions are absent.
     */
    public static String of(Topology topology) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (DataOutputStream out = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(),
                    digest))) {
                out.writeUTF(DOMAIN);
                out.writeLong(topology.tableId());
                out.writeLong(topology.periodId());
                out.writeLong(topology.periodStartTso());
                out.writeLong(topology.baseIndexId());
                out.writeLong(topology.changelogIndexId());
                out.writeInt(topology.baseSchemaVersion());
                out.writeInt(topology.changelogSchemaHash());
                out.writeInt(topology.partitions().size());
                for (var partition : new TreeMap<>(topology.partitions()).entrySet()) {
                    out.writeLong(partition.getKey());
                    out.writeUTF(partition.getValue().name());
                    var tablets = new TreeMap<>(partition.getValue().baseToChangelogTablet());
                    out.writeInt(tablets.size());
                    for (var tablet : tablets.entrySet()) {
                        out.writeLong(tablet.getKey());
                        out.writeLong(tablet.getValue());
                    }
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot encode window source layout", e);
        }
    }
}
