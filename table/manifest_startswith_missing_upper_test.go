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

func TestManifestEvaluatorStartsWithMissingUpperBound(t *testing.T) {
	tests := []struct {
		name      string
		fieldType iceberg.Type
		prefix    iceberg.Literal
		lower     []byte
		want      bool
	}{
		{
			name:      "string can match",
			fieldType: iceberg.PrimitiveTypes.String,
			prefix:    iceberg.NewLiteral("ap"),
			lower:     []byte("aardvark"),
			want:      true,
		},
		{
			name:      "binary can match",
			fieldType: iceberg.PrimitiveTypes.Binary,
			prefix:    iceberg.NewLiteral([]byte("ap")),
			lower:     []byte("aardvark"),
			want:      true,
		},
		{
			name:      "string lower bound excludes prefix",
			fieldType: iceberg.PrimitiveTypes.String,
			prefix:    iceberg.NewLiteral("ap"),
			lower:     []byte("zebra"),
			want:      false,
		},
		{
			name:      "binary lower bound excludes prefix",
			fieldType: iceberg.PrimitiveTypes.Binary,
			prefix:    iceberg.NewLiteral([]byte("ap")),
			lower:     []byte("zebra"),
			want:      false,
		},
		{
			name:      "empty prefix can match",
			fieldType: iceberg.PrimitiveTypes.String,
			prefix:    iceberg.NewLiteral(""),
			lower:     []byte("aardvark"),
			want:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(1, iceberg.NestedField{
				ID: 1, Name: "key", Type: tt.fieldType, Required: false,
			})
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1}, FieldID: 1000, Name: "key", Transform: iceberg.IdentityTransform{},
			})
			lower := tt.lower
			manifest := iceberg.NewManifestBuilder(1, "", 0, 0, 0).Partitions([]iceberg.FieldSummary{
				{ContainsNull: false, LowerBound: &lower},
			}).Build()

			filter := iceberg.LiteralPredicate(iceberg.OpStartsWith, iceberg.Reference("key"), tt.prefix)
			evaluate, err := newManifestEvaluator(spec, schema, filter, true)
			require.NoError(t, err)

			got, err := evaluate(manifest)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}
