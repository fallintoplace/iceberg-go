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
	"encoding/json"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func multiSourceSortOrder(t *testing.T, sourceIDs []int) table.SortOrder {
	t.Helper()

	transform, err := iceberg.ParseTransform("multi-source[2]")
	require.NoError(t, err)

	order, err := table.NewSortOrder(4, []table.SortField{
		{
			SourceIDs: sourceIDs,
			Transform: transform,
			Direction: table.SortDESC,
			NullOrder: table.NullsLast,
		},
		{
			SourceIDs: []int{31},
			Transform: iceberg.IdentityTransform{},
			Direction: table.SortASC,
			NullOrder: table.NullsFirst,
		},
	})
	require.NoError(t, err)

	return order
}

func TestAssignFreshSortOrderIDsPreservesAllSources(t *testing.T) {
	old := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 11, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 21, Name: "right", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 31, Name: "single", Type: iceberg.PrimitiveTypes.String},
	)
	fresh := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 101, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 102, Name: "right", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 103, Name: "single", Type: iceberg.PrimitiveTypes.String},
	)
	order := multiSourceSortOrder(t, []int{21, 11})

	remapped, err := table.AssignFreshSortOrderIDsWithID(order, old, fresh, 9)
	require.NoError(t, err)
	require.Equal(t, 9, remapped.OrderID())
	require.Equal(t, []int{102, 101}, remapped.Field(0).SourceIDs)
	require.Equal(t, []int{103}, remapped.Field(1).SourceIDs)
	require.Equal(t, order.Field(0).Transform, remapped.Field(0).Transform)
	require.Equal(t, order.Field(0).Direction, remapped.Field(0).Direction)
	require.Equal(t, order.Field(0).NullOrder, remapped.Field(0).NullOrder)
	require.Equal(t, []int{21, 11}, order.Field(0).SourceIDs)

	encoded, err := json.Marshal(remapped)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"order-id": 9,
		"fields": [
			{"source-ids": [102, 101], "transform": "multi-source[2]", "direction": "desc", "null-order": "nulls-last"},
			{"source-id": 103, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
		]
	}`, string(encoded))
}

func TestAssignFreshSortOrderIDsRejectsMissingAdditionalSource(t *testing.T) {
	old := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 11, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 21, Name: "right", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 31, Name: "single", Type: iceberg.PrimitiveTypes.String},
	)
	fresh := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 101, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 103, Name: "single", Type: iceberg.PrimitiveTypes.String},
	)

	_, err := table.AssignFreshSortOrderIDsWithID(multiSourceSortOrder(t, []int{11, 999}), old, fresh, 9)
	require.ErrorContains(t, err, "cannot find source column id 999 in old schema")

	_, err = table.AssignFreshSortOrderIDsWithID(multiSourceSortOrder(t, []int{11, 21}), old, fresh, 9)
	require.ErrorContains(t, err, "cannot find field right in fresh schema")
}

func TestNewMetadataPreservesMultiSourceSortField(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 11, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 21, Name: "right", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 31, Name: "single", Type: iceberg.PrimitiveTypes.String},
	)
	order := multiSourceSortOrder(t, []int{21, 11})

	metadata, err := table.NewMetadata(schema, nil, order, "s3://bucket/table", iceberg.Properties{"format-version": "3"})
	require.NoError(t, err)
	left, ok := metadata.CurrentSchema().FindFieldByName("left")
	require.True(t, ok)
	right, ok := metadata.CurrentSchema().FindFieldByName("right")
	require.True(t, ok)
	require.Equal(t, []int{right.ID, left.ID}, metadata.SortOrder().Field(0).SourceIDs)
}
