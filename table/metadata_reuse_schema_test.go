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

package table

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

func TestReuseExistingSchemaDoesNotAddSchemaUpdate(t *testing.T) {
	builder := builderWithoutChanges(2)
	reused := schema()
	reused.ID = 99 // Same fields with a different caller-supplied ID.

	require.NoError(t, builder.AddSchema(&reused))
	require.Empty(t, builder.updates)
	require.Nil(t, builder.lastAddedSchemaID)
	require.Len(t, builder.schemaList, 1)
	require.ErrorIs(t, builder.SetCurrentSchemaID(-1), iceberg.ErrInvalidArgument)
}

func TestReuseNewlyAddedSchemaRetainsLastAddedID(t *testing.T) {
	builder := builderWithoutChanges(2)
	original := schema()
	fields := append(original.Fields(), iceberg.NestedField{
		ID: 4, Name: "added", Type: iceberg.PrimitiveTypes.String,
	})
	added := iceberg.NewSchema(10, fields...)
	require.NoError(t, builder.AddSchema(added))
	require.Len(t, builder.updates, 1)

	reused := iceberg.NewSchema(22, fields...)
	require.NoError(t, builder.AddSchema(reused))
	require.Len(t, builder.updates, 1, "reusing an addition must not stage it twice")
	require.NotNil(t, builder.lastAddedSchemaID)
	require.Equal(t, added.ID, *builder.lastAddedSchemaID)
	require.NoError(t, builder.SetCurrentSchemaID(-1))
	require.Len(t, builder.updates, 2)
	require.Equal(t, -1, builder.updates[1].(*setCurrentSchemaUpdate).SchemaID)

	replayed, err := MetadataBuilderFromBase(builder.base, "")
	require.NoError(t, err)
	for _, update := range builder.updates {
		require.NoError(t, update.Apply(replayed))
	}
	metadata, err := replayed.Build()
	require.NoError(t, err)
	require.Equal(t, added.ID, metadata.CurrentSchema().ID)
}

func TestReuseExistingSchemaCanRepairLastColumnID(t *testing.T) {
	builder := builderWithoutChanges(2)
	builder.lastColumnId = 1 // Simulate an older writer persisting a stale counter.
	reused := schema()
	reused.ID = 44

	require.NoError(t, builder.AddSchema(&reused))
	require.Equal(t, 3, builder.lastColumnId)
	require.Len(t, builder.updates, 1)
	add, ok := builder.updates[0].(*addSchemaUpdate)
	require.True(t, ok)
	require.Equal(t, 0, add.Schema.ID, "the wire update must reference the reused schema ID")
}
