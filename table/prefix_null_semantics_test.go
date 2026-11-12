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
	"context"
	"slices"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

// A NULL value does not start with any prefix, and therefore matches
// NOT STARTS WITH, even when written as NOT(STARTS WITH).
func TestPrefixFiltersMatchNullStrings(t *testing.T) {
	name := iceberg.Reference("name")
	cases := []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"starts with", iceberg.StartsWith(name, "a"), []int64{1}},
		{"not starts with", iceberg.NotStartsWith(name, "a"), []int64{2, 3, 4}},
		{"not of starts with", iceberg.NewNot(iceberg.StartsWith(name, "a")), []int64{2, 3, 4}},
		{"not of not starts with", iceberg.NewNot(iceberg.NotStartsWith(name, "a")), []int64{1}},
		{"starts with or null", iceberg.NewOr(iceberg.StartsWith(name, "a"), iceberg.IsNull(name)), []int64{1, 2}},
	}

	for _, version := range []string{"2", "3"} {
		for _, tc := range cases {
			t.Run("v"+version+"/"+tc.name, func(t *testing.T) {
				// id=1 has "a", id=2 has NULL, id=3 has "c", id=4 has "d".
				tbl := newCopyOnWriteNullRowsTable(t, version)
				got := scanIDsMatching(t, tbl, tc.filter)
				slices.Sort(got)
				require.Equal(t, tc.want, got)
			})
		}
	}
}

// A column added after the data file was written reads as NULL for every
// old row and must have the same prefix-filter behavior as a stored NULL.
func TestPrefixFiltersOnMissingNullableColumn(t *testing.T) {
	name := iceberg.Reference("new_name")
	cases := []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"starts with", iceberg.StartsWith(name, "a"), []int64{}},
		{"not starts with", iceberg.NotStartsWith(name, "a"), []int64{1, 2, 3, 4}},
		{"not of starts with", iceberg.NewNot(iceberg.StartsWith(name, "a")), []int64{1, 2, 3, 4}},
		{"not of not starts with", iceberg.NewNot(iceberg.NotStartsWith(name, "a")), []int64{}},
	}

	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			tbl := newCopyOnWriteNullRowsTable(t, version)
			txn := tbl.NewTransaction()
			require.NoError(t, txn.UpdateSchema(true, false).
				AddColumn([]string{"new_name"}, iceberg.PrimitiveTypes.String, "", false, nil).Commit())
			tbl, err := txn.Commit(context.Background())
			require.NoError(t, err)

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got := scanIDsMatching(t, tbl, tc.filter)
					slices.Sort(got)
					require.Equal(t, tc.want, got)
				})
			}
		})
	}
}

func TestCopyOnWriteNotStartsWithDeletesNullStrings(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			tbl := newCopyOnWriteNullRowsTable(t, version)
			txn := tbl.NewTransaction()
			require.NoError(t, txn.Delete(context.Background(),
				iceberg.NotStartsWith(iceberg.Reference("name"), "a"), nil))
			tbl, err := txn.Commit(context.Background())
			require.NoError(t, err)

			got := scanIDs(t, tbl)
			slices.Sort(got)
			require.Equal(t, []int64{1}, got)
		})
	}
}
