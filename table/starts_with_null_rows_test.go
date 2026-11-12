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
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// StartsWith and NotStartsWith use Iceberg's two-valued semantics on NULL,
// including when the positive predicate is negated explicitly.
func TestStartsWithNullRows(t *testing.T) {
	value := iceberg.Reference("value")
	cases := []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"starts with", iceberg.StartsWith(value, "ab"), []int64{1}},
		{"not starts with", iceberg.NotStartsWith(value, "ab"), []int64{2, 3, 4}},
		{"not of starts with", iceberg.NewNot(iceberg.StartsWith(value, "ab")), []int64{2, 3, 4}},
		{"not of not starts with", iceberg.NewNot(iceberg.NotStartsWith(value, "ab")), []int64{1}},
		{"not starts with and is null", iceberg.NewAnd(iceberg.NotStartsWith(value, "ab"), iceberg.IsNull(value)), []int64{3}},
	}

	for _, mode := range []string{table.WriteModeCopyOnWrite, table.WriteModeMergeOnRead} {
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				tbl := newNullableStringTable(t, mode)
				requireNullRowsScanAndDelete(t, tbl, tc.filter, tc.want, 4)
			})
		}
	}
}

func newNullableStringTable(t *testing.T, mode string) *table.Table {
	t.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "value", Type: iceberg.PrimitiveTypes.String},
	)
	location := filepath.ToSlash(t.TempDir())
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion: "2",
			table.WriteDeleteModeKey:    mode,
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "null_string"}, meta, metaLoc, fsF, cat)

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "value", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil))
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4}, nil)
	bldr.Field(1).(*array.StringBuilder).AppendValues(
		[]string{"abc", "xyz", "", ""}, []bool{true, true, false, true})
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	r, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer r.Release()

	tbl, err = tbl.Append(context.Background(), r, nil)
	require.NoError(t, err)
	return tbl
}
