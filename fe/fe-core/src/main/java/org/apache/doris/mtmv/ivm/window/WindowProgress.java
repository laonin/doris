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

import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.EOFException;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.TreeMap;

/** Canonical event progress for one source cut. Does not include pending repairs or publish a result. */
public record WindowProgress(Cut cut, WatermarkState state) {
    private static final int VERSION = 1;

    public WindowProgress {
        Objects.requireNonNull(cut, "cut");
        Objects.requireNonNull(state, "state");
    }

    /** Write only after the caller has established a complete transaction boundary. */
    public void write(DataOutput out, int max) throws IOException {
        if (max < 0) {
            throw new IllegalArgumentException("max");
        }
        Map<Long, WatermarkState.PartitionProgress> parts = state.partitions();
        if (parts.size() > max) {
            throw new IOException("too many partitions");
        }
        long maxEvent = Long.MIN_VALUE;
        boolean anyEvent = false;
        for (Map.Entry<Long, WatermarkState.PartitionProgress> e : parts.entrySet()) {
            if (e.getKey() < 0) {
                throw new IOException("bad partition id");
            }
            if (e.getValue().maxEventMillis().isPresent()) {
                long v = e.getValue().maxEventMillis().getAsLong();
                maxEvent = anyEvent ? Math.max(maxEvent, v) : v;
                anyEvent = true;
            }
        }
        if (state.watermarkMillis().isPresent()
                && (!anyEvent || state.watermarkMillis().getAsLong() > maxEvent)) {
            throw new IOException("watermark exceeds max event");
        }
        out.writeByte(VERSION);
        out.writeLong(cut.sourceTableId());
        out.writeLong(cut.viewGeneration());
        out.writeLong(cut.throughTso());
        writeOpt(out, state.watermarkMillis());
        out.writeInt(parts.size());
        for (Map.Entry<Long, WatermarkState.PartitionProgress> e : new TreeMap<>(parts).entrySet()) {
            WatermarkState.PartitionProgress p = e.getValue();
            out.writeLong(e.getKey());
            out.writeLong(p.generation());
            writeOpt(out, p.maxEventMillis());
            out.writeByte(p.idle() ? 1 : 0);
            out.writeLong(p.lastActivityCommitMillis());
        }
    }

    /** Reject checkpoints from unsupported versions before consuming any variable-sized input. */
    public static WindowProgress read(DataInput in, int max) throws IOException {
        if (max < 0) {
            throw new IllegalArgumentException("max");
        }
        try {
            int version = in.readUnsignedByte();
            if (version != VERSION) {
                throw new IOException("unsupported version " + version);
            }
            Cut cut = new Cut(in.readLong(), in.readLong(), in.readLong());
            OptionalLong wm = readOpt(in);
            int n = in.readInt();
            if (n < 0 || n > max) {
                throw new IOException("bad partition count");
            }
            Map<Long, WatermarkState.PartitionProgress> parts = new TreeMap<>();
            long prev = -1;
            long maxEvent = Long.MIN_VALUE;
            boolean anyEvent = false;
            for (int i = 0; i < n; i++) {
                long id = in.readLong();
                if (id < 0) {
                    throw new IOException("negative partition id");
                }
                if (i > 0 && id == prev) {
                    throw new IOException("duplicate partition id");
                }
                if (i > 0 && id < prev) {
                    throw new IOException("non-canonical order");
                }
                prev = id;
                long gen = in.readLong();
                OptionalLong ev = readOpt(in);
                int idle = in.readUnsignedByte();
                if (idle > 1) {
                    throw new IOException("bad idle flag");
                }
                long act = in.readLong();
                if (ev.isPresent()) {
                    maxEvent = anyEvent ? Math.max(maxEvent, ev.getAsLong()) : ev.getAsLong();
                    anyEvent = true;
                }
                parts.put(id, new WatermarkState.PartitionProgress(gen, ev, idle == 1, act));
            }
            if (wm.isPresent() && (!anyEvent || wm.getAsLong() > maxEvent)) {
                throw new IOException("watermark exceeds max event");
            }
            return new WindowProgress(cut, new WatermarkState(wm, parts));
        } catch (EOFException e) {
            throw new IOException("truncated", e);
        } catch (IllegalArgumentException e) {
            throw new IOException("invalid state", e);
        }
    }

    private static void writeOpt(DataOutput out, OptionalLong v) throws IOException {
        out.writeByte(v.isPresent() ? 1 : 0);
        if (v.isPresent()) {
            out.writeLong(v.getAsLong());
        }
    }

    private static OptionalLong readOpt(DataInput in) throws IOException {
        int f = in.readUnsignedByte();
        if (f > 1) {
            throw new IOException("bad optional flag");
        }
        return f == 0 ? OptionalLong.empty() : OptionalLong.of(in.readLong());
    }
}
