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

import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Component;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.zip.CRC32C;

/**
 * Bounded payload shared by the native result transaction journal and MTMV image.
 * Transaction identity fences retries even when the previous input range is identical.
 * A string group is the lossless canonical representation of the single grouping column.
 */
public record WindowCommit(long viewId, long transactionId, long previousTransactionId, long epoch,
        long previousTso, WindowProgress next, WindowRepairState<String> repairs, String sourceIdentity) {
    private static final int LEGACY_VERSION = 1;
    private static final int IDENTITY_VERSION = 2;
    private static final int IDENTITY_BYTES = 64;
    private static final Pattern IDENTITY = Pattern.compile("[0-9a-f]{" + IDENTITY_BYTES + "}");
    private static final int MAX_PARTITIONS = 4096;
    private static final int MAX_KEYS = 4096;
    private static final int MAX_GROUP_LENGTH = 1024;
    private static final int MAX_BYTES = 512 * 1024;
    private static final Comparator<Key<String>> ORDER = Comparator
            .comparing(Key<String>::group, Comparator.nullsFirst(Comparator.naturalOrder()))
            .thenComparingLong(Key::startMillis).thenComparingLong(Key::endMillis);

    /** Legacy callers continue to emit the original, identity-free v1 record. */
    public WindowCommit(long viewId, long transactionId, long previousTransactionId, long epoch,
            long previousTso, WindowProgress next, WindowRepairState<String> repairs) {
        this(viewId, transactionId, previousTransactionId, epoch, previousTso, next, repairs, null);
    }

    public WindowCommit {
        if (sourceIdentity != null && !IDENTITY.matcher(sourceIdentity).matches()) {
            throw new IllegalArgumentException("Invalid window source identity");
        }
        Cut cut = next.cut();
        if (viewId <= 0 || transactionId <= 0 || previousTransactionId < 0 || transactionId == previousTransactionId
                || epoch < 0 || previousTso < 0 || previousTso >= cut.throughTso()
                || cut.sourceTableId() <= 0 || cut.viewGeneration() <= 0 || next.state().partitions().isEmpty()
                || repairs.generation() != cut.viewGeneration() || repairs.classifiedThroughTso() != cut.throughTso()) {
            throw new IllegalArgumentException("Inconsistent window publication");
        }
    }

    /** Called under the view write lock, before logging the result transaction. */
    public void checkPredecessor(WindowCommit previous) {
        if (previous == null) {
            if (previousTransactionId != 0 || previousTso != 0) {
                throw new IllegalStateException("Missing initial window checkpoint");
            }
            return;
        }
        Cut cut = previous.next.cut();
        if (previousTransactionId != previous.transactionId || viewId != previous.viewId
                || epoch < previous.epoch || previousTso != cut.throughTso()
                || next.cut().sourceTableId() != cut.sourceTableId()
                || next.cut().viewGeneration() != cut.viewGeneration()) {
            throw new IllegalStateException("Stale window publisher or discontinuous source");
        }
        if (!Objects.equals(sourceIdentity, previous.sourceIdentity)) {
            throw new IllegalStateException("Window source identity changed");
        }
        WatermarkState oldState = previous.next.state();
        WatermarkState newState = next.state();
        if (oldState.watermarkMillis().isPresent() && (newState.watermarkMillis().isEmpty()
                || newState.watermarkMillis().getAsLong() < oldState.watermarkMillis().getAsLong())) {
            throw new IllegalStateException("Window watermark regressed");
        }
        oldState.partitions().forEach((id, old) -> {
            WatermarkState.PartitionProgress now = newState.partitions().get(id);
            if (now == null || now.generation() != old.generation()
                    || now.lastActivityCommitMillis() < old.lastActivityCommitMillis()
                    || (old.maxEventMillis().isPresent() && (now.maxEventMillis().isEmpty()
                    || now.maxEventMillis().getAsLong() < old.maxEventMillis().getAsLong()))) {
                throw new IllegalStateException("Missing or regressed window partition " + id);
            }
        });
    }

    public String encode() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(sourceIdentity == null ? LEGACY_VERSION : IDENTITY_VERSION);
        out.writeLong(viewId);
        out.writeLong(transactionId);
        out.writeLong(previousTransactionId);
        out.writeLong(epoch);
        out.writeLong(previousTso);
        if (sourceIdentity != null) {
            out.write(sourceIdentity.getBytes(StandardCharsets.US_ASCII));
        }
        next.write(out, MAX_PARTITIONS);
        int remaining = MAX_KEYS;
        for (Component<String> component : repairs.components()) {
            remaining -= component.keys().size();
            if (remaining < 0) {
                throw new IOException("Too many pending window keys");
            }
        }
        // Components are disjoint, so their first sorted keys are unique.
        out.writeInt(repairs.components().size());
        for (Component<String> component : repairs.components().stream()
                .sorted(Comparator.comparing(c -> c.keys().stream().min(ORDER).orElseThrow(), ORDER)).toList()) {
            out.writeLong(component.earliestCommitTso());
            out.writeLong(component.latestCommitTso());
            out.writeInt(component.keys().size());
            for (Key<String> key : component.keys().stream().sorted(ORDER).toList()) {
                if (key.startMillis() >= key.endMillis()
                        || (key.group() != null && key.group().length() > MAX_GROUP_LENGTH)) {
                    throw new IOException("Invalid window repair key");
                }
                out.writeBoolean(key.group() != null);
                if (key.group() != null) {
                    out.writeUTF(key.group());
                }
                out.writeLong(key.startMillis());
                out.writeLong(key.endMillis());
                if (bytes.size() > MAX_BYTES - Integer.BYTES) {
                    throw new IOException("Window publication exceeds journal budget");
                }
            }
        }
        CRC32C checksum = new CRC32C();
        checksum.update(bytes.toByteArray());
        out.writeInt((int) checksum.getValue());
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    public static WindowCommit decode(String value) throws IOException {
        if (value == null || value.length() > 4 * ((MAX_BYTES + 2) / 3)) {
            throw new IOException("Invalid window publication length");
        }
        try {
            byte[] bytes = Base64.getDecoder().decode(value);
            if (bytes.length <= Integer.BYTES || bytes.length > MAX_BYTES) {
                throw new IOException("Invalid window publication length");
            }
            CRC32C checksum = new CRC32C();
            checksum.update(bytes, 0, bytes.length - Integer.BYTES);
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            int version = in.readUnsignedByte();
            if (version != LEGACY_VERSION && version != IDENTITY_VERSION) {
                throw new IOException("Unsupported window publication version");
            }
            long viewId = in.readLong();
            long txn = in.readLong();
            long previous = in.readLong();
            long epoch = in.readLong();
            long previousTso = in.readLong();
            String sourceIdentity = null;
            if (version == IDENTITY_VERSION) {
                byte[] identity = new byte[IDENTITY_BYTES];
                in.readFully(identity);
                sourceIdentity = new String(identity, StandardCharsets.US_ASCII);
                if (!IDENTITY.matcher(sourceIdentity).matches()) {
                    throw new IOException("Invalid window source identity");
                }
            }
            WindowProgress progress = WindowProgress.read(in, MAX_PARTITIONS);
            Set<Component<String>> components = readComponents(in);
            if (in.readInt() != (int) checksum.getValue() || in.available() != 0) {
                throw new IOException("Damaged window publication");
            }
            Cut cut = progress.cut();
            WindowCommit result = new WindowCommit(viewId, txn, previous, epoch, previousTso, progress,
                    WindowRepairState.restore(cut.viewGeneration(), cut.throughTso(), components), sourceIdentity);
            if (!result.encode().equals(value)) {
                throw new IOException("Non-canonical window publication");
            }
            return result;
        } catch (IllegalArgumentException ex) {
            throw new IOException("Invalid window publication", ex);
        }
    }

    private static Set<Component<String>> readComponents(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > MAX_KEYS) {
            throw new IOException("Invalid repair component count");
        }
        Set<Component<String>> groups = new HashSet<>();
        int remaining = MAX_KEYS;
        for (int i = 0; i < count; i++) {
            long first = in.readLong();
            long last = in.readLong();
            int size = in.readInt();
            if (size < 1 || size > remaining) {
                throw new IOException("Invalid repair key count");
            }
            remaining -= size;
            Set<Key<String>> keys = new HashSet<>();
            for (int j = 0; j < size; j++) {
                String group = in.readBoolean() ? in.readUTF() : null;
                keys.add(new Key<>(group, in.readLong(), in.readLong()));
            }
            groups.add(new Component<>(keys, first, last));
        }
        return groups;
    }
}
