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

package internal

import "testing"

// A non-null Parquet chunk without min/max must not contribute partial
// file-level bounds from the other chunks. Purely null chunks are safe to skip.
func TestParquetChunkHasUnboundedValues(t *testing.T) {
	tests := []struct {
		name         string
		hasMinMax    bool
		hasNullCount bool
		nullCount    int64
		numValues    int64
		want         bool
	}{
		{"known bounds", true, false, 0, 100, false},
		{"missing min max with non-null values", false, true, 1, 100, true},
		{"missing min max with unknown null count", false, false, 0, 100, true},
		{"all-null chunk needs no bounds", false, true, 100, 100, false},
		{"empty chunk needs no bounds", false, true, 0, 0, false},
		{"inconsistent null count cannot justify pruning", false, true, 101, 100, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parquetChunkHasUnboundedValues(tc.hasMinMax, tc.hasNullCount, tc.nullCount, tc.numValues)
			if got != tc.want {
				t.Fatalf("parquetChunkHasUnboundedValues() = %t, want %t", got, tc.want)
			}
		})
	}
}
