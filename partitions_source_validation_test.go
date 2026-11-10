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

package iceberg_test

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

func TestPartitionSpecRejectsInvalidSourceTypes(t *testing.T) {
	tests := []struct {
		name      string
		schema    *iceberg.Schema
		sourceID  int
		transform iceberg.Transform
		wantError string
	}{
		{
			name: "bucket boolean",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "flag", Type: iceberg.PrimitiveTypes.Boolean}),
			sourceID:  1,
			transform: iceberg.BucketTransform{NumBuckets: 16},
			wantError: "invalid source type boolean",
		},
		{
			name: "year string",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "name", Type: iceberg.PrimitiveTypes.String}),
			sourceID:  1,
			transform: iceberg.YearTransform{},
			wantError: "invalid source type string",
		},
		{
			name: "non-primitive source",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "record", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 2, Name: "value", Type: iceberg.PrimitiveTypes.Int32})}),
			sourceID:  1,
			transform: iceberg.IdentityTransform{},
			wantError: "non-primitive source field",
		},
		{
			name: "list element",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "items", Type: iceberg.NewListType(
					2, iceberg.PrimitiveTypes.Int32, false)}),
			sourceID:  2,
			transform: iceberg.IdentityTransform{},
			wantError: "non-struct parent",
		},
		{
			name: "map value",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "mapping", Type: iceberg.NewMapType(
					2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.Int32, false)}),
			sourceID:  3,
			transform: iceberg.BucketTransform{NumBuckets: 16},
			wantError: "non-struct parent",
		},
		{
			name: "struct field inside list",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "items", Type: iceberg.NewListType(
					2, iceberg.NewStructType(
						iceberg.NestedField{ID: 3, Name: "value", Type: iceberg.PrimitiveTypes.Int32}), false)}),
			sourceID:  3,
			transform: iceberg.IdentityTransform{},
			wantError: "non-struct parent",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := iceberg.NewPartitionSpecOpts(
				iceberg.AddPartitionFieldBySourceID(tt.sourceID, "partition", tt.transform, tt.schema, nil),
			)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, tt.wantError)

			// The same validation must apply to a spec rebound for an update.
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{tt.sourceID},
				FieldID:   1000,
				Name:      "partition",
				Transform: tt.transform,
			})
			_, err = spec.BindToSchema(tt.schema, nil, nil)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, tt.wantError)
		})
	}
}

func TestPartitionSpecAcceptsStructNestedSourceAndVoidTombstone(t *testing.T) {
	t.Run("nested struct primitive", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "record", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "value", Type: iceberg.PrimitiveTypes.Int32})})
		spec, err := iceberg.NewPartitionSpecOpts(
			iceberg.AddPartitionFieldBySourceID(2, "partition", iceberg.BucketTransform{NumBuckets: 16}, schema, nil),
		)
		require.NoError(t, err)

		_, err = spec.BindToSchema(schema, nil, nil)
		require.NoError(t, err)
	})

	t.Run("void tombstone for list element", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "items", Type: iceberg.NewListType(
				2, iceberg.PrimitiveTypes.Int32, false)})
		_, err := iceberg.NewPartitionSpecOpts(
			iceberg.AddPartitionFieldBySourceID(2, "tombstone", iceberg.VoidTransform{}, schema, nil),
		)
		require.NoError(t, err)
	})
}
