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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSerializeUnsortedSortOrder(t *testing.T) {
	data, err := json.Marshal(table.UnsortedSortOrder)
	require.NoError(t, err)
	assert.JSONEq(t, `{"order-id": 0, "fields": []}`, string(data))
}

func TestSerializeSortOrder(t *testing.T) {
	sortOrder, err := table.NewSortOrder(
		22,
		[]table.SortField{
			{SourceIDs: []int{19}, Transform: iceberg.IdentityTransform{}, NullOrder: table.NullsFirst, Direction: table.SortASC},
			{SourceIDs: []int{25}, Transform: iceberg.BucketTransform{NumBuckets: 4}, NullOrder: table.NullsLast, Direction: table.SortDESC},
			{SourceIDs: []int{22}, Transform: iceberg.VoidTransform{}, NullOrder: table.NullsFirst, Direction: table.SortASC},
		},
	)
	require.NoError(t, err)
	data, err := json.Marshal(sortOrder)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"order-id": 22,
		"fields": [
			{"source-id": 19, "transform": "identity", "direction": "asc", "null-order": "nulls-first"},
			{"source-id": 25, "transform": "bucket[4]", "direction": "desc", "null-order": "nulls-last"},
			{"source-id": 22, "transform": "void", "direction": "asc", "null-order": "nulls-first"}
		]
	}`, string(data))
}

func TestNewSortOrderRejectsNilTransform(t *testing.T) {
	_, err := table.NewSortOrder(1, []table.SortField{{
		SourceIDs: []int{19},
		NullOrder: table.NullsFirst,
		Direction: table.SortASC,
	}})
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrInvalidTransform)
	assert.Contains(t, err.Error(), "has no transform")
}

func TestNewSortOrderAcceptsValidTransform(t *testing.T) {
	sortOrder, err := table.NewSortOrder(1, []table.SortField{{
		SourceIDs: []int{19},
		Transform: iceberg.IdentityTransform{},
		NullOrder: table.NullsFirst,
		Direction: table.SortASC,
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, sortOrder.OrderID())
	assert.Equal(t, 1, sortOrder.Len())
}

func TestSortOrderCheckCompatibilityWithValidTransform(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 19, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	sortOrder, err := table.NewSortOrder(1, []table.SortField{{
		SourceIDs: []int{19},
		Transform: iceberg.IdentityTransform{},
		NullOrder: table.NullsFirst,
		Direction: table.SortASC,
	}})
	require.NoError(t, err)
	require.NoError(t, sortOrder.CheckCompatibility(schema))
}

func TestUnmarshalSortOrderDefaults(t *testing.T) {
	var order table.SortOrder
	require.NoError(t, json.Unmarshal([]byte(`{"fields": []}`), &order))
	assert.Equal(t, table.UnsortedSortOrder, order)

	require.NoError(t, json.Unmarshal([]byte(`{"fields": [{"source-id": 19, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}]}`), &order))
	assert.Equal(t, table.InitialSortOrderID, order.OrderID())
}

func TestUnmarshalInvalidSortOrderID(t *testing.T) {
	var order table.SortOrder
	require.ErrorContains(t, json.Unmarshal([]byte(`{"order-id": 0, "fields": [{"source-id": 19, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}]}`), &order), "invalid sort order ID: sort order ID 0 is reserved for unsorted order")
}

func TestUnmarshalInvalidSortDirection(t *testing.T) {
	badJson := `{
		"order-id": 22,
		"fields": [
			{"source-id": 19, "transform": "identity", "direction": "foobar", "null-order": "nulls-first"},
			{"source-id": 25, "transform": "bucket[4]", "direction": "desc", "null-order": "nulls-last"},
			{"source-id": 22, "transform": "void", "direction": "asc", "null-order": "nulls-first"}
		]
	}`

	var order table.SortOrder
	err := json.Unmarshal([]byte(badJson), &order)
	assert.ErrorIs(t, err, table.ErrInvalidSortDirection)
}

func TestUnmarshalInvalidSortNullOrder(t *testing.T) {
	badJson := `{
		"order-id": 22,
		"fields": [
			{"source-id": 19, "transform": "identity", "direction": "asc", "null-order": "foobar"},
			{"source-id": 25, "transform": "bucket[4]", "direction": "desc", "null-order": "nulls-last"},
			{"source-id": 22, "transform": "void", "direction": "asc", "null-order": "nulls-first"}
		]
	}`

	var order table.SortOrder
	err := json.Unmarshal([]byte(badJson), &order)
	assert.ErrorIs(t, err, table.ErrInvalidNullOrder)
}

func TestUnmarshalInvalidSortTransform(t *testing.T) {
	badJson := `{
		"order-id": 22,
		"fields": [
			{"source-id": 19, "transform": "foobar", "direction": "asc", "null-order": "nulls-first"},
			{"source-id": 25, "transform": "bucket[4]", "direction": "desc", "null-order": "nulls-last"},
			{"source-id": 22, "transform": "void", "direction": "asc", "null-order": "nulls-first"}
		]
	}`

	var order table.SortOrder
	err := json.Unmarshal([]byte(badJson), &order)
	assert.ErrorIs(t, err, iceberg.ErrInvalidTransform)
}

func TestSortFieldMultiArgSourceIDs(t *testing.T) {
	t.Run("unmarshal with source-ids", func(t *testing.T) {
		jsonData := `{"source-ids": [2, 3], "transform": "identity", "direction": "asc", "null-order": "nulls-first"}`
		var field table.SortField
		err := json.Unmarshal([]byte(jsonData), &field)
		require.NoError(t, err)
		assert.Equal(t, 2, field.SourceID())
		assert.Equal(t, []int{2, 3}, field.SourceIDs)
	})

	t.Run("unmarshal with both source-id and source-ids errors", func(t *testing.T) {
		jsonData := `{"source-id": 1, "source-ids": [2], "transform": "identity", "direction": "asc", "null-order": "nulls-first"}`
		var field table.SortField
		err := json.Unmarshal([]byte(jsonData), &field)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cannot contain both source-id and source-ids")
	})

	t.Run("marshal multi-arg round-trip", func(t *testing.T) {
		field := table.SortField{
			SourceIDs: []int{2, 3},
			Transform: iceberg.IdentityTransform{},
			Direction: table.SortASC,
			NullOrder: table.NullsFirst,
		}
		data, err := json.Marshal(&field)
		require.NoError(t, err)
		assert.Contains(t, string(data), `"source-ids"`)
		assert.NotContains(t, string(data), `"source-id"`)

		var decoded table.SortField
		err = json.Unmarshal(data, &decoded)
		require.NoError(t, err)
		assert.Equal(t, 2, decoded.SourceID())
		assert.Equal(t, []int{2, 3}, decoded.SourceIDs)
	})

	t.Run("marshal single-arg uses source-id", func(t *testing.T) {
		field := table.SortField{
			SourceIDs: []int{1},
			Transform: iceberg.IdentityTransform{},
			Direction: table.SortASC,
			NullOrder: table.NullsFirst,
		}
		data, err := json.Marshal(&field)
		require.NoError(t, err)
		assert.Contains(t, string(data), `"source-id"`)
		assert.NotContains(t, string(data), `"source-ids"`)
	})
}

func TestAssignFreshSortOrderIDsPreservesAllSources(t *testing.T) {
	oldSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 10, Name: "first", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 20, Name: "second", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 30, Name: "third", Type: iceberg.PrimitiveTypes.Int32},
	)
	// The new schema reorders the columns and gives them unrelated IDs.
	freshSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 100, Name: "second", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 200, Name: "third", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 300, Name: "first", Type: iceberg.PrimitiveTypes.Int32},
	)
	sortOrder, err := table.NewSortOrder(7, []table.SortField{
		{
			SourceIDs: []int{20, 10, 30},
			Transform: iceberg.IdentityTransform{},
			Direction: table.SortDESC,
			NullOrder: table.NullsLast,
		},
		{
			SourceIDs: []int{30},
			Transform: iceberg.IdentityTransform{},
			Direction: table.SortASC,
			NullOrder: table.NullsFirst,
		},
	})
	require.NoError(t, err)

	remapped, err := table.AssignFreshSortOrderIDsWithID(sortOrder, oldSchema, freshSchema, 19)
	require.NoError(t, err)
	assert.Equal(t, 19, remapped.OrderID())

	var fields []table.SortField
	for _, field := range remapped.Fields() {
		fields = append(fields, field)
	}
	require.Len(t, fields, 2)
	assert.Equal(t, []int{100, 300, 200}, fields[0].SourceIDs)
	assert.Equal(t, table.SortDESC, fields[0].Direction)
	assert.Equal(t, table.NullsLast, fields[0].NullOrder)
	assert.Equal(t, []int{200}, fields[1].SourceIDs)

	// The original sort order must not be modified by remapping.
	for _, field := range sortOrder.Fields() {
		assert.Equal(t, []int{20, 10, 30}, field.SourceIDs)
		break
	}

	data, err := json.Marshal(remapped)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"order-id": 19,
		"fields": [
			{"source-ids": [100, 300, 200], "transform": "identity", "direction": "desc", "null-order": "nulls-last"},
			{"source-id": 200, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
		]
	}`, string(data))
}

func TestAssignFreshSortOrderIDsRejectsMissingSecondarySources(t *testing.T) {
	oldSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 10, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 20, Name: "right", Type: iceberg.PrimitiveTypes.Int32},
	)
	fullSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 30, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 40, Name: "right", Type: iceberg.PrimitiveTypes.Int32},
	)
	partialSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 30, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
	)
	for _, tt := range []struct {
		name      string
		sourceIDs []int
		fresh     *iceberg.Schema
		wantError string
	}{
		{"missing old secondary source", []int{10, 99}, fullSchema, "source column id 99"},
		{"missing fresh secondary source", []int{10, 20}, partialSchema, "field right"},
		{"empty sources", nil, fullSchema, "no source IDs"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			order, err := table.NewSortOrder(7, []table.SortField{{
				SourceIDs: tt.sourceIDs,
				Transform: iceberg.IdentityTransform{},
				Direction: table.SortASC,
				NullOrder: table.NullsFirst,
			}})
			require.NoError(t, err)

			_, err = table.AssignFreshSortOrderIDsWithID(order, oldSchema, tt.fresh, 8)
			require.ErrorContains(t, err, tt.wantError)
		})
	}
}

func TestNewMetadataPreservesMultiSourceSortOrder(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 71, Name: "first", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 92, Name: "second", Type: iceberg.PrimitiveTypes.Int32},
	)
	sortOrder, err := table.NewSortOrder(55, []table.SortField{{
		SourceIDs: []int{92, 71},
		Transform: iceberg.IdentityTransform{},
		Direction: table.SortDESC,
		NullOrder: table.NullsLast,
	}})
	require.NoError(t, err)

	meta, err := table.NewMetadata(schema, nil, sortOrder, "s3://warehouse/db/table",
		iceberg.Properties{table.PropertyFormatVersion: "3"})
	require.NoError(t, err)
	require.Len(t, meta.SortOrders(), 1)

	data, err := json.Marshal(meta.SortOrders()[0])
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"order-id": 1,
		"fields": [
			{"source-ids": [2, 1], "transform": "identity", "direction": "desc", "null-order": "nulls-last"}
		]
	}`, string(data))
}
