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

package view

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestViewUpdateRejectsMissingRequiredFields(t *testing.T) {
	cases := []struct {
		name, json, required string
	}{
		{"missing action", `{}`, "action"},
		{"null action", `{"action":null}`, "action"},
		{"missing uuid", `{"action":"assign-uuid"}`, "uuid"},
		{"missing format", `{"action":"upgrade-format-version"}`, "format-version"},
		{"missing schema", `{"action":"add-schema"}`, "schema"},
		{"null schema", `{"action":"add-schema","schema":null}`, "schema"},
		{"missing location", `{"action":"set-location"}`, "location"},
		{"missing properties", `{"action":"set-properties"}`, "updates"},
		{"missing removed keys", `{"action":"remove-properties"}`, "removals"},
		{"missing version", `{"action":"add-view-version"}`, "view-version"},
		{"null version", `{"action":"add-view-version","view-version":null}`, "view-version"},
		{"missing current version", `{"action":"set-current-view-version"}`, "view-version-id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			updates := Updates{NewSetLocationUpdate("existing")}
			err := json.Unmarshal([]byte("["+tc.json+"]"), &updates)
			require.ErrorContains(t, err, tc.required)
			require.Len(t, updates, 1, "failed decoding must not mutate the previous updates")
			require.Equal(t, UpdateSetLocation, updates[0].Action())
		})
	}
}

func TestViewUpdateAllowsEmptyPropertyCollections(t *testing.T) {
	var updates Updates
	err := json.Unmarshal([]byte(`[
		{"action":"set-properties","updates":{}},
		{"action":"remove-properties","removals":[]}
	]`), &updates)
	require.NoError(t, err)
	require.Len(t, updates, 2)
}

func TestViewUpdateRejectsNilBuilderPayloadsWithoutPanicking(t *testing.T) {
	builder := NewMetadataBuilder()
	require.ErrorIs(t, NewAddSchemaUpdate(nil).Apply(builder), ErrInvalidViewMetadata)

	builder = NewMetadataBuilder()
	require.ErrorIs(t, NewAddViewVersionUpdate(nil).Apply(builder), ErrInvalidViewMetadata)
}
