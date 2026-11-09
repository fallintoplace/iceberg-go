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

package maintenance

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

type changingCleanupCatalog struct {
	current *table.Table
}

func (c *changingCleanupCatalog) LoadTable(_ context.Context, _ table.Identifier) (*table.Table, error) {
	return c.current, nil
}

func (*changingCleanupCatalog) CommitTable(context.Context, table.Identifier, []table.Requirement, []table.Update) (table.Metadata, string, error) {
	return nil, "", errors.New("unexpected commit")
}

func TestExecuteOrphanCleanupRejectsCatalogMetadataAdvance(t *testing.T) {
	ctx := context.Background()
	fs := iceio.NewMemFS()
	location := "mem://stale-plan/table"
	firstMetadata := location + "/metadata/v1.metadata.json"
	secondMetadata := location + "/metadata/v2.metadata.json"
	orphan := location + "/data/unreferenced.parquet"

	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	require.NoError(t, fs.WriteFile(ctx, firstMetadata, nil))
	require.NoError(t, fs.WriteFile(ctx, orphan, []byte("old data")))

	cat := &changingCleanupCatalog{}
	factory := func(context.Context) (iceio.IO, error) { return fs, nil }
	identifier := table.Identifier{"db", "stale_plan"}
	tbl := table.New(identifier, meta, firstMetadata, factory, cat)
	cat.current = tbl

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(time.Hour))
	require.NoError(t, err)
	require.Contains(t, plan.Files(), orphan)

	// A different commit became live while the user reviewed the plan.
	cat.current = table.New(identifier, meta, secondMetadata, factory, cat)
	_, err = ExecuteOrphanCleanup(ctx, tbl, plan)
	require.ErrorIs(t, err, table.ErrInvalidMetadata)

	file, err := fs.Open(ctx, orphan)
	require.NoError(t, err, "stale plans must not delete files")
	require.NoError(t, file.Close())
}

func TestExecuteOrphanCleanupRejectsWrongTable(t *testing.T) {
	ctx := context.Background()
	fs := iceio.NewMemFS()
	location := "mem://foreign-plan/table"
	metadataLocation := location + "/metadata/v1.metadata.json"
	orphan := location + "/data/unreferenced.parquet"
	factory := func(context.Context) (iceio.IO, error) { return fs, nil }

	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	require.NoError(t, fs.WriteFile(ctx, metadataLocation, nil))
	require.NoError(t, fs.WriteFile(ctx, orphan, []byte("old data")))
	tbl := table.New(table.Identifier{"db", "first"}, meta, metadataLocation, factory, nil)
	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(time.Hour))
	require.NoError(t, err)
	require.Contains(t, plan.Files(), orphan)

	otherMeta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	other := table.New(table.Identifier{"db", "second"}, otherMeta, metadataLocation, factory, nil)
	_, err = ExecuteOrphanCleanup(ctx, other, plan)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

	file, err := fs.Open(ctx, orphan)
	require.NoError(t, err, fmt.Sprintf("foreign plan unexpectedly deleted %s", orphan))
	require.NoError(t, file.Close())
}
