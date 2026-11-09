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

func TestReuseExistingPartitionSpecDoesNotAddUpdate(t *testing.T) {
	builder := builderWithoutChanges(2)
	reused := builder.specs[0]

	require.NoError(t, builder.AddPartitionSpec(&reused, false))
	require.Empty(t, builder.updates)
	require.Len(t, builder.specs, 1)
	require.Nil(t, builder.lastAddedPartitionID)
	require.ErrorIs(t, builder.SetDefaultSpecID(-1), iceberg.ErrInvalidArgument)
}

func TestReuseStagedPartitionSpecDoesNotAddTwice(t *testing.T) {
	builder := builderWithoutChanges(2)
	added := iceberg.NewPartitionSpecID(12, iceberg.PartitionField{
		SourceIDs: []int{1},
		Name: "x_bucket",
		Transform: iceberg.BucketTransform{NumBuckets: 3},
	})
	require.NoError(t, builder.AddPartitionSpec(&added, false))
	require.Len(t, builder.updates, 1)
	require.Len(t, builder.specs, 2)
	id := builder.specs[1].ID()

	reused := builder.specs[1]
	require.NoError(t, builder.AddPartitionSpec(&reused, false))
	require.Len(t, builder.updates, 1, "the previously staged spec cannot be re-added")
	require.NotNil(t, builder.lastAddedPartitionID)
	require.Equal(t, id, *builder.lastAddedPartitionID)

	require.NoError(t, builder.SetDefaultSpecID(-1))
	require.Len(t, builder.updates, 2)
	require.Equal(t, -1, builder.updates[1].(*setDefaultSpecUpdate).SpecID)

	replayed, err := MetadataBuilderFromBase(builder.base, "")
	require.NoError(t, err)
	for _, update := range builder.updates {
		require.NoError(t, update.Apply(replayed))
	}
	metadata, err := replayed.Build()
	require.NoError(t, err)
	require.Equal(t, id, metadata.DefaultPartitionSpec())
}
