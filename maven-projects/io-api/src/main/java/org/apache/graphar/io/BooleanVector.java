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

package org.apache.graphar.io;

/**
 * A {@link ColumnType.Kind#BOOLEAN} column that gives its values as {@code boolean}, without
 * creating an object per value.
 */
public interface BooleanVector extends ValueVector {
    /**
     * Returns the value at zero-based {@code index}.
     *
     * @throws IllegalStateException if the value is null
     */
    boolean get(int index);

    @Override
    default Object getObject(int index) {
        return isNull(index) ? null : get(index);
    }
}
