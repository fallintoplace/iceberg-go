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
	"encoding/json"
	"errors"
	"testing"

	"github.com/apache/iceberg-go"
)

func TestMetadataRejectsMalformedDefaultNameMapping(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "renamed", Required: false, Type: iceberg.PrimitiveTypes.Int64,
	})

	for _, tc := range []struct {
		name  string
		value string
	}{
		{"invalid JSON", "{not-json"},
		{"object instead of array", `{"field-id":1,"names":["old_name"]}`},
		{"JSON null", "null"},
		{"empty property", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			props := iceberg.Properties{DefaultNameMappingKey: tc.value}
			_, err := NewMetadata(schema, iceberg.UnpartitionedSpec,
				UnsortedSortOrder, "file:///tmp/name-mapping", props)
			if !errors.Is(err, ErrInvalidMetadata) {
				t.Fatalf("expected ErrInvalidMetadata for malformed name mapping, got %v", err)
			}
		})
	}

	// An empty JSON array is a valid (although non-useful) mapping.
	for _, mapping := range []string{
		"[]",
		`[{"field-id":1,"names":["old_name","renamed"]}]`,
	} {
		props := iceberg.Properties{DefaultNameMappingKey: mapping}
		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec,
			UnsortedSortOrder, "file:///tmp/name-mapping", props)
		if err != nil {
			t.Fatalf("valid default name mapping %s rejected: %v", mapping, err)
		}
		if meta.NameMapping() == nil {
			t.Fatalf("valid default name mapping %s was discarded", mapping)
		}
	}
}

func TestParseMetadataRejectsMalformedDefaultNameMapping(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "renamed", Required: false, Type: iceberg.PrimitiveTypes.Int64,
	})
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec,
		UnsortedSortOrder, "file:///tmp/name-mapping", nil)
	if err != nil {
		t.Fatal(err)
	}

	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	object["properties"] = json.RawMessage(`{"schema.name-mapping.default":"{not-json"}`)
	raw, err = json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := ParseMetadataBytes(raw); !errors.Is(err, ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for a persisted malformed mapping, got %v", err)
	}
}
