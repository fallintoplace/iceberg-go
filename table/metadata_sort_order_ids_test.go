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

	"github.com/stretchr/testify/require"
)

func TestMetadataRejectsDuplicateSortOrderIDs(t *testing.T) {
	builder := builderWithoutChanges(2)
	require.Len(t, builder.sortOrderList, 1)
	builder.sortOrderList = append(builder.sortOrderList, builder.sortOrderList[0])

	_, err := builder.Build()
	require.ErrorIs(t, err, ErrInvalidMetadata)
	require.ErrorContains(t, err, "duplicate sort order ID 1")
}

func TestMetadataChecksSortOrdersWithUnsortedDefault(t *testing.T) {
	t.Run("duplicate non-default IDs", func(t *testing.T) {
		builder := builderWithoutChanges(2)
		builder.defaultSortOrderID = UnsortedSortOrderID
		builder.sortOrderList = append(builder.sortOrderList, builder.sortOrderList[0])

		_, err := builder.Build()
		require.ErrorIs(t, err, ErrInvalidMetadata)
		require.ErrorContains(t, err, "duplicate sort order ID 1")
	})

	t.Run("reserved unsorted ID has fields", func(t *testing.T) {
		builder := builderWithoutChanges(2)
		invalid := builder.sortOrderList[0]
		invalid.orderID = UnsortedSortOrderID
		builder.sortOrderList = []SortOrder{invalid}
		builder.defaultSortOrderID = UnsortedSortOrderID

		_, err := builder.Build()
		require.ErrorIs(t, err, ErrInvalidMetadata)
		require.ErrorContains(t, err, "reserved for unsorted order")
	})
}

func TestMetadataAcceptsValidDefaultSortOrders(t *testing.T) {
	builder := builderWithoutChanges(2)
	_, err := builder.Build()
	require.NoError(t, err)

	builder.defaultSortOrderID = UnsortedSortOrderID
	_, err = builder.Build()
	require.NoError(t, err)
}
