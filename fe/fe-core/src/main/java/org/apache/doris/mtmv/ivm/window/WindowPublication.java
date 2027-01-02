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

import com.google.gson.annotations.SerializedName;

import java.io.IOException;

/**
 * Immutable catalog image. A COMMITTED transaction reserves its predecessor across
 * restarts, but its progress is not a read boundary until the result becomes VISIBLE.
 */
public final class WindowPublication {
    @SerializedName("visible")
    private final String visible;
    @SerializedName("pending")
    private final String pending;

    private WindowPublication(String visible, String pending) {
        this.visible = visible;
        this.pending = pending;
    }

    public static WindowPublication empty() {
        return new WindowPublication(null, null);
    }

    public WindowCommit visible() {
        return visible == null ? null : parse(visible);
    }

    public boolean publishing() {
        return pending != null;
    }

    public void checkNext(WindowCommit commit) {
        if (pending != null) {
            throw new IllegalStateException("Previous window transaction is still publishing");
        }
        commit.checkPredecessor(visible());
    }

    /** Validate both journal stages, including replay after a catalog image. */
    public WindowPublication advance(String payload, long transactionId, long viewId, boolean publish) {
        WindowCommit commit = parse(payload);
        if (commit.viewId() != viewId || commit.transactionId() != transactionId) {
            throw new IllegalStateException("Window journal transaction identity mismatch");
        }
        if (payload.equals(visible)) {
            return this;
        }
        if (pending != null) {
            if (!pending.equals(payload)) {
                throw new IllegalStateException("Conflicting window journal entry");
            }
            commit.checkPredecessor(visible());
            return publish ? new WindowPublication(payload, null) : this;
        }
        if (publish) {
            throw new IllegalStateException("No committed window result for visibility");
        }
        checkNext(commit);
        return new WindowPublication(visible, payload);
    }

    public static WindowCommit parse(String encoded) {
        try {
            return WindowCommit.decode(encoded);
        } catch (IOException e) {
            throw new IllegalStateException("Invalid window publication journal entry", e);
        }
    }
}
