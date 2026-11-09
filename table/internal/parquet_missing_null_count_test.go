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

func TestAddParquetNullCountMissingLaterChunk(t *testing.T) {
	counts := make(map[int]int64)
	missing := make(map[int]struct{})

	addParquetNullCount(counts, missing, 1, true, 3)
	addParquetNullCount(counts, missing, 1, false, 0)
	addParquetNullCount(counts, missing, 1, true, 4)
	if _, ok := counts[1]; ok {
		t.Fatalf("partial null count must not be published: %v", counts)
	}

	// A missing count for one field must not affect unrelated fields.
	addParquetNullCount(counts, missing, 2, true, 5)
	if got := counts[2]; got != 5 {
		t.Fatalf("other field's null count = %d, want 5", got)
	}
}

func TestAddParquetNullCountMissingFirstChunk(t *testing.T) {
	counts := make(map[int]int64)
	missing := make(map[int]struct{})

	addParquetNullCount(counts, missing, 1, false, 0)
	addParquetNullCount(counts, missing, 1, true, 0)
	if _, ok := counts[1]; ok {
		t.Fatalf("unknown count must remain absent, even when later groups report zero: %v", counts)
	}
}

func TestAddParquetNullCountAllChunksKnown(t *testing.T) {
	counts := make(map[int]int64)
	missing := make(map[int]struct{})

	addParquetNullCount(counts, missing, 1, true, 2)
	addParquetNullCount(counts, missing, 1, true, 3)
	if got := counts[1]; got != 5 {
		t.Fatalf("null count = %d, want 5", got)
	}
}
