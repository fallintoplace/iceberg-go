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

package table_test

import (
	"testing"

	"github.com/apache/iceberg-go"
)

// Iceberg's NOT STARTS WITH is true for null input, unlike SQL's
// NOT(starts_with(...)). Both scans and filtered deletes must keep the null
// row in the match set.
func TestNotStartsWithMatchesNullRows(t *testing.T) {
	ref := iceberg.Reference("name")
	tests := []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"not starts with", iceberg.NotStartsWith(ref, "a"), []int64{2, 3, 4}},
		{"not starts with empty prefix", iceberg.NotStartsWith(ref, ""), []int64{2}},
		{"not of starts with", iceberg.NewNot(iceberg.StartsWith(ref, "a")), []int64{2, 3, 4}},
		{"starts with", iceberg.StartsWith(ref, "a"), []int64{1}},
	}

	for _, version := range []string{"2", "3"} {
		for _, tt := range tests {
			t.Run("v"+version+"/"+tt.name, func(t *testing.T) {
				tbl := newCopyOnWriteNullRowsTable(t, version)
				requireNullRowsScanAndDelete(t, tbl, tt.filter, tt.want, 4)
			})
		}
	}
}
