/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.graphar.writer;

import java.io.Closeable;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Appends unsorted edge records to one spill file per vertex partition, keeping at most {@value
 * #MAX_OPEN_PARTITIONS} files open at a time.
 */
final class PartitionSpill implements Closeable {
    private static final int MAX_OPEN_PARTITIONS = 32;

    private final Path workDirectory;
    private final EdgeRecordCodec codec;
    private final LinkedHashMap<Long, DataOutputStream> outputs =
            new LinkedHashMap<>(16, 0.75F, true);

    PartitionSpill(Path workDirectory, EdgeRecordCodec codec) {
        this.workDirectory = workDirectory;
        this.codec = codec;
    }

    static Path path(Path workDirectory, long partition) {
        return workDirectory.resolve("partition-" + partition + ".bin");
    }

    void write(long partition, EdgeRecord record) throws IOException {
        DataOutputStream output = outputs.get(partition);
        if (output == null) {
            if (outputs.size() == MAX_OPEN_PARTITIONS) {
                Iterator<Map.Entry<Long, DataOutputStream>> eldest = outputs.entrySet().iterator();
                eldest.next().getValue().close();
                eldest.remove();
            }
            output = SpillFiles.append(path(workDirectory, partition));
            outputs.put(partition, output);
        }
        codec.write(output, record);
    }

    @Override
    public void close() throws IOException {
        try {
            SpillFiles.closeAll(outputs.values());
        } finally {
            outputs.clear();
        }
    }
}
