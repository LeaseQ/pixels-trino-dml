/*
 * Copyright 2022 PixelsDB.
 *
 * This file is part of Pixels.
 *
 * Pixels is free software: you can redistribute it and/or modify
 * it under the terms of the Affero GNU General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Pixels is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * Affero GNU General Public License for more details.
 *
 * You should have received a copy of the Affero GNU General Public
 * License along with Pixels.  If not, see
 * <https://www.gnu.org/licenses/>.
 */
package io.pixelsdb.pixels.trino;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.ObjectMapperProvider;
import io.airlift.log.Logger;
import io.pixelsdb.pixels.common.exception.RetinaException;
import io.pixelsdb.pixels.common.exception.MetadataException;
import io.pixelsdb.pixels.common.exception.IndexException;
import io.pixelsdb.pixels.common.index.UpdateBatchRowSetCodec;
import io.pixelsdb.pixels.common.index.service.IndexService;
import io.pixelsdb.pixels.common.index.service.IndexServiceProvider;
import io.pixelsdb.pixels.common.metadata.MetadataService;
import io.pixelsdb.pixels.common.metadata.domain.*;
import io.pixelsdb.pixels.common.physical.Storage;
import io.pixelsdb.pixels.common.retina.RetinaService;
import io.pixelsdb.pixels.common.turbo.ExecutorType;
import io.pixelsdb.pixels.core.PixelsProto;
import io.pixelsdb.pixels.core.TypeDescription;
import io.pixelsdb.pixels.core.stats.RangeStats;
import io.pixelsdb.pixels.core.stats.StatsRecorder;
import io.pixelsdb.pixels.daemon.MetadataProto;
import io.pixelsdb.pixels.executor.aggregation.FunctionType;
import io.pixelsdb.pixels.planner.plan.logical.Table;
import io.pixelsdb.pixels.trino.exception.PixelsErrorCode;
import io.pixelsdb.pixels.trino.impl.PixelsMetadataProxy;
import io.pixelsdb.pixels.trino.impl.PixelsTrinoConfig;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.*;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;

import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.base.Verify.verifyNotNull;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.pixelsdb.pixels.trino.properties.PixelsTableProperties.*;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

/**
 * @author tao
 * @author hank
 * @author tianxiao
 **/
public class PixelsMetadata implements ConnectorMetadata
{
    private static final Logger logger = Logger.get(PixelsMetadata.class);
    private static final int PRIMARY_KEY_RESOLVE_BATCH_SIZE = Integer.getInteger(
            "pixels.update.primary-key-resolve-batch-size", 65_536);
    private static final int PRIMARY_KEY_RESOLVE_PARALLELISM = Math.max(1, Integer.getInteger(
            // Resolve independent primary-key batches concurrently; the system property remains
            // available for deployments that need to cap IndexServer pressure.
            "pixels.update.primary-key-resolve-parallelism", 16));
    private record PrimaryKeyResolution(long tableId, long indexId, List<PixelsColumnHandle> columns) {}
    private static final JsonCodec<ConnectorViewDefinition> ViewCodec =
            new JsonCodecFactory(new ObjectMapperProvider()).jsonCodec(ConnectorViewDefinition.class);

    private static double nanosToMillis(long nanos)
    {
        return nanos / 1_000_000.0;
    }

    private final String connectorId;
    private final PixelsMetadataProxy metadataProxy;
    private final PixelsTrinoConfig config;
    private final PixelsTransactionHandle transHandle;

    public PixelsMetadata(PixelsConnectorId connectorId, PixelsMetadataProxy metadataProxy,
                          PixelsTrinoConfig config, PixelsTransactionHandle transHandle)
    {
        this.connectorId = requireNonNull(connectorId, "connectorId is null").toString();
        this.metadataProxy = requireNonNull(metadataProxy, "metadataProxy is null");
        this.config = requireNonNull(config, "config is null");
        this.transHandle = requireNonNull(transHandle, "transHandle is null");
    }

    private static String getKeyColumnsString
            (List<String> pkColNames, List<Column> pixelsColumns, SchemaTableName schemaTableName) throws JsonProcessingException
    {
        KeyColumns keyColumns = new KeyColumns();
        for (String pkColumnName : pkColNames)
        {
            boolean find = false;
            for (Column column : pixelsColumns)
            {
                if (column.getName().equalsIgnoreCase(pkColumnName))
                {
                    find = true;
                    keyColumns.addKeyColumnIds((int) column.getId());
                    break;
                }
            }
            if (!find)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "Table '" + schemaTableName + "' doesn't have column: '" + pkColumnName + "'");
            }
        }

        ObjectMapper mapper = new ObjectMapper();
        return mapper.writeValueAsString(keyColumns);
    }

    private static Optional<PixelsColumnHandle> getVariableColumnHandle(
            Map<String, ColumnHandle> assignments, ConnectorExpression expression)
    {
        requireNonNull(assignments, "assignments is null");
        requireNonNull(expression, "expression is null");
        if (!(expression instanceof Variable))
        {
            return Optional.empty();
        }

        String name = ((Variable) expression).getName();
        ColumnHandle columnHandle = assignments.get(name);
        verifyNotNull(columnHandle, "No assignment for %s", name);
        return Optional.of(((PixelsColumnHandle) columnHandle));
    }

    @Override
    public boolean schemaExists(ConnectorSession session, String schemaName)
    {
        try
        {
            return this.metadataProxy.existSchema(schemaName);
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return listSchemaNamesInternal();
    }

    private List<String> listSchemaNamesInternal()
    {
        List<String> schemaNameList = null;
        try
        {
            schemaNameList = metadataProxy.getSchemaNames();
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
        return schemaNameList;
    }

    @Override
    public PixelsTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName,
                                            Optional<ConnectorTableVersion> startVersion,
                                            Optional<ConnectorTableVersion> endVersion)
    {
        requireNonNull(tableName, "tableName is null");
        try
        {
            if (metadataProxy.existTable(tableName.getSchemaName(), tableName.getTableName()))
            {
                List<PixelsColumnHandle> columns;
                io.pixelsdb.pixels.common.metadata.domain.Table table;
                try
                {
                    /*
                     * Issue #485:
                     * This is the first methods to be called for a table accessed by a query.
                     * So we refresh the cache for the table here. All the following operations during query parsing
                     * and query planning can directly get the table's metadata from the metadata cache, without sending
                     * duplicated requests to pixels metadata server.
                     */
                    metadataProxy.refreshCachedTableAndColumns(
                            transHandle.getTransId(), tableName.getSchemaName(), tableName.getTableName());
                    table = metadataProxy.getTable(transHandle.getTransId(), tableName.getSchemaName(), tableName.getTableName());
                    if (table.getLayouts().isEmpty())
                    {
                        throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                                "layouts not found for table '" + tableName + "'");
                    }
                    // initially, get all the columns from the table.
                    columns = metadataProxy.getTableColumns(
                            connectorId, transHandle.getTransId(), tableName.getSchemaName(), tableName.getTableName());
                } catch (MetadataException e)
                {
                    throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
                }
                List<String> storagePaths = new LinkedList<>();
                for (Layout layout : table.getLayouts().get())
                {
                    Collections.addAll(storagePaths, layout.getCompactPathUris());
                    Collections.addAll(storagePaths, layout.getOrderedPathUris());
                }
                PixelsTableHandle tableHandle = new PixelsTableHandle(
                        connectorId, tableName.getSchemaName(), tableName.getTableName(),
                        tableName.getTableName() + "_" + UUID.randomUUID()
                                .toString().replace("-", ""),
                        columns, TupleDomain.all(), // match all tuples at the beginning.
                        Table.TableType.BASE, null, null, table.getStorageScheme(), storagePaths);
                return tableHandle;
            }
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
        return null;
    }

    @Override
    public ConnectorInsertTableHandle beginInsert(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            List<ColumnHandle> columns,
            RetryMode retryMode)
    {
        requireNonNull(columns, "columns is null");
        PixelsTableHandle pixelsTableHandle = requirePixelsBaseTable(tableHandle);
        transHandle.markWriteOperation();
        List<PixelsColumnHandle> writeColumns = columns.stream()
                .map(PixelsMetadata::requirePixelsColumn)
                .collect(toImmutableList());
        return new PixelsInsertTableHandle(pixelsTableHandle, writeColumns);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(
            ConnectorSession session,
            ConnectorInsertTableHandle insertHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<io.airlift.slice.Slice> fragments,
            Collection<io.trino.spi.statistics.ComputedStatistics> computedStatistics)
    {
        transHandle.markWriteOperation();
        if (!(insertHandle instanceof PixelsInsertTableHandle pixelsInsertTableHandle)) {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "Pixels INSERT received an invalid insert handle");
        }
        requireNonNull(fragments, "fragments is null");
        List<PixelsInsertFragment.Decoded> completedFiles = new ArrayList<>();
        for (io.airlift.slice.Slice fragment : fragments) {
            PixelsInsertFragment.Decoded decoded;
            try {
                decoded = PixelsInsertFragment.decode(fragment);
            }
            catch (RuntimeException e) {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "invalid Pixels INSERT fragment", e);
            }
            completedFiles.add(decoded);
        }
        if (completedFiles.isEmpty()) {
            return Optional.empty();
        }
        try {
            long publishStart = System.nanoTime();
            long layoutStart = System.nanoTime();
            PixelsTableHandle table = pixelsInsertTableHandle.getTableHandle();
            List<Layout> layouts = metadataProxy.getDataLayouts(table.getSchemaName(), table.getTableName());
            long layoutNanos = System.nanoTime() - layoutStart;
            long metadataLookupNanos = 0L;
            long metadataUpdateNanos = 0L;
            long retinaNanos = 0L;
            for (PixelsInsertFragment.Decoded decoded : completedFiles) {
                // Trino may return an empty writer fragment for a split that
                // received no rows.  Never publish its zero-byte placeholder
                // as a readable REGULAR Pixels file.
                if (decoded.numRowGroups() <= 0) {
                    continue;
                }
                Path path = layouts.stream()
                        .flatMap(layout -> layout.getOrderedPaths().stream())
                        .filter(candidate -> candidate.getId() == decoded.pathId())
                        .findFirst()
                        .orElseThrow(() -> new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                                "Pixels INSERT ordered path is absent from metadata: " + decoded.pathId()));
                String fullPath = path.getUri().endsWith("/")
                        ? path.getUri() + decoded.fileName()
                        : path.getUri() + "/" + decoded.fileName();
                long metadataLookupStart = System.nanoTime();
                long fileId = metadataProxy.getMetadataService().getFileId(fullPath);
                File file = metadataProxy.getMetadataService().getFileById(fileId);
                metadataLookupNanos += System.nanoTime() - metadataLookupStart;
                if (file == null || file.getType() != File.Type.TEMPORARY_INGEST ||
                        file.getPathId() != decoded.pathId() || !decoded.fileName().equals(file.getName())) {
                    throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                            "Pixels INSERT temporary file does not match its worker fragment: " + fullPath);
                }
                file.setType(File.Type.REGULAR);
                file.setNumRowGroup(decoded.numRowGroups());
                file.setMinRowId(decoded.minRowId());
                file.setMaxRowId(decoded.maxRowId());
                long metadataUpdateStart = System.nanoTime();
                if (!metadataProxy.getMetadataService().updateFile(file)) {
                    throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                            "Pixels INSERT failed to publish file metadata as REGULAR: " + fullPath);
                }
                File publishedFile = metadataProxy.getMetadataService().getFileById(fileId);
                if (publishedFile == null || publishedFile.getType() != File.Type.REGULAR) {
                    throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                            "Pixels INSERT metadata did not become REGULAR: " + fullPath);
                }
                metadataUpdateNanos += System.nanoTime() - metadataUpdateStart;
                // INSERT writes the ordered file directly. Publish its row-group
                // visibility so normal scans and subsequent UPDATEs can resolve
                // the Retina bitmap.
                long retinaStart = System.nanoTime();
                RetinaService.Instance().addVisibility(File.getFilePath(path, file));
                retinaNanos += System.nanoTime() - retinaStart;
            }
            logger.info("[PIXELS_INSERT_PUBLISH_METRIC] table=%s fragments=%s layout_ms=%.3f metadata_lookup_ms=%.3f metadata_update_ms=%.3f retina_ms=%.3f total_ms=%.3f",
                    table.getSchemaTableName(),
                    completedFiles.size(),
                    layoutNanos / 1_000_000.0,
                    metadataLookupNanos / 1_000_000.0,
                    metadataUpdateNanos / 1_000_000.0,
                    retinaNanos / 1_000_000.0,
                    (System.nanoTime() - publishStart) / 1_000_000.0);
        }
        catch (MetadataException | RetinaException e) {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                    "failed to publish Pixels INSERT files for " +
                            pixelsInsertTableHandle.getTableHandle().getSchemaTableName(), e);
        }
        return Optional.empty();
    }

    @Override
    public Optional<ConnectorTableHandle> applyUpdate(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            Map<ColumnHandle, Constant> assignments)
    {
        requireNonNull(assignments, "assignments is null");
        if (assignments.isEmpty())
        {
            return Optional.empty();
        }

        PixelsTableHandle pixelsTableHandle = requirePixelsBaseTable(tableHandle);
        transHandle.markWriteOperation();
        Map<PixelsColumnHandle, Constant> pixelAssignments = new LinkedHashMap<>();
        for (Map.Entry<ColumnHandle, Constant> assignment : assignments.entrySet())
        {
            pixelAssignments.put(
                    requirePixelsColumn(assignment.getKey()),
                    requireNonNull(assignment.getValue(), "assignment value is null"));
        }
        try {
            long metadataStart = System.nanoTime();
            PrimaryKeyResolution resolution = resolvePrimaryKeyResolution(pixelsTableHandle);
            logger.info("[PIXELS_UPDATE_METRIC] table=%s phase=metadata metadata_ms=%.3f",
                    pixelsTableHandle.getSchemaTableName(), nanosToMillis(System.nanoTime() - metadataStart));
            Map<PixelsColumnHandle, Domain> domains = pixelsTableHandle.getConstraint().getDomains()
                    .orElse(Map.of());
            boolean exactEligible = PixelsUpdateExecutor.isFinitePrimaryKeyConstraint(
                    resolution.columns(), domains);
            logger.info("[PIXELS_UPDATE_ROUTE] table=%s phase=apply_update executor=%s exact_eligible=%s " +
                            "domain_count=%d domain_summary=%s primary_key_count=%d",
                    pixelsTableHandle.getSchemaTableName(), transHandle.getExecutorType(), exactEligible,
                    domains.size(), summarizePrimaryKeyDomains(resolution.columns(), domains),
                    resolution.columns().size());
            if (!exactEligible)
            {
                // Leave the MergeWriter plan intact so Trino uses the
                // worker-side MergeSink fallback for non-indexable predicates.
                return Optional.empty();
            }
            return Optional.of(PixelsUpdateTableHandle.withPrimaryKeyColumns(
                    pixelsTableHandle, pixelAssignments, resolution.columns(),
                    resolution.tableId(), resolution.indexId()));
        }
        catch (MetadataException e) {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                    "failed to resolve the Pixels UPDATE primary key", e);
        }
    }

    @Override
    public RowChangeParadigm getRowChangeParadigm(
            ConnectorSession session,
            ConnectorTableHandle tableHandle)
    {
        requirePixelsBaseTable(tableHandle);
        return RowChangeParadigm.CHANGE_ONLY_UPDATED_COLUMNS;
    }

    @Override
    public ColumnHandle getMergeRowIdColumnHandle(
            ConnectorSession session,
            ConnectorTableHandle tableHandle)
    {
        PixelsTableHandle pixelsTableHandle = requirePixelsBaseTable(tableHandle);
        try
        {
            return new PixelsRowIdColumnHandle(resolvePrimaryKeyColumns(pixelsTableHandle).get(0));
        }
        catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                    "failed to resolve the Pixels UPDATE row id", e);
        }
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            RetryMode retryMode)
    {
        return beginPixelsMerge(tableHandle, List.of());
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            Map<Integer, Collection<ColumnHandle>> updateAssignments,
            RetryMode retryMode)
    {
        List<PixelsColumnHandle> updatedColumns = updateAssignments.values().stream()
                .flatMap(Collection::stream)
                .filter(PixelsColumnHandle.class::isInstance)
                .map(PixelsColumnHandle.class::cast)
                .distinct()
                .toList();
        return beginPixelsMerge(tableHandle, updatedColumns);
    }

    private ConnectorMergeTableHandle beginPixelsMerge(
            ConnectorTableHandle tableHandle,
            List<PixelsColumnHandle> updatedColumns)
    {
        if (updatedColumns.isEmpty())
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "Pixels merge currently supports UPDATE only; DELETE is not supported");
        }
        transHandle.markWriteOperation();
        PixelsTableHandle pixelsTableHandle = requirePixelsBaseTable(tableHandle);
        try
        {
            io.pixelsdb.pixels.common.metadata.domain.Table table = metadataProxy.getMetadataService()
                    .getTable(pixelsTableHandle.getSchemaName(), pixelsTableHandle.getTableName());
            SinglePointIndex primaryIndex = metadataProxy.getMetadataService().getPrimaryIndex(table.getId());
            if (primaryIndex == null)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "Pixels UPDATE requires a primary index on " + pixelsTableHandle.getSchemaTableName());
            }
            List<PixelsColumnHandle> primaryKeyColumns = resolvePrimaryKeyColumns(pixelsTableHandle);
            logger.info("[PIXELS_UPDATE_ROUTE] table=%s phase=begin_merge path=merge_fallback " +
                            "updated_column_count=%d primary_key_count=%d",
                    pixelsTableHandle.getSchemaTableName(), updatedColumns.size(),
                    primaryKeyColumns.size());
            return new PixelsMergeTableHandle(
                    pixelsTableHandle, table.getId(), primaryIndex.getId(),
                    primaryKeyColumns, updatedColumns,
                    transHandle.getTimestamp());
        }
        catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR,
                    "failed to begin Pixels UPDATE merge", e);
        }
    }

    @Override
    public void finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle mergeHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<io.airlift.slice.Slice> fragments,
            Collection<io.trino.spi.statistics.ComputedStatistics> computedStatistics)
    {
        if (!(mergeHandle instanceof PixelsMergeTableHandle))
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "Pixels UPDATE received an invalid merge handle");
        }
    }

    private PrimaryKeyResolution resolvePrimaryKeyResolution(PixelsTableHandle tableHandle)
            throws MetadataException
    {
        io.pixelsdb.pixels.common.metadata.domain.Table table = metadataProxy.getMetadataService()
                .getTable(tableHandle.getSchemaName(), tableHandle.getTableName());
        SinglePointIndex primaryIndex = metadataProxy.getMetadataService().getPrimaryIndex(table.getId());
        if (primaryIndex == null || primaryIndex.getKeyColumns() == null ||
                primaryIndex.getKeyColumns().getKeyColumnIds().isEmpty())
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "Pixels UPDATE requires a primary index on " + tableHandle.getSchemaTableName());
        }

        List<Column> metadataColumns = metadataProxy.getMetadataService().getColumns(
                tableHandle.getSchemaName(), tableHandle.getTableName(), false);
        List<PixelsColumnHandle> primaryKeyColumns = new ArrayList<>();
        for (Integer keyColumnId : primaryIndex.getKeyColumns().getKeyColumnIds())
        {
            Column keyColumn = metadataColumns.stream()
                    .filter(column -> column.getId() == keyColumnId)
                    .findFirst()
                    .orElseThrow(() -> new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                            "primary-key column is not present in metadata: " + keyColumnId));
            PixelsColumnHandle keyHandle = tableHandle.getColumns().stream()
                    .filter(column -> column.getColumnName().equalsIgnoreCase(keyColumn.getName()))
                    .findFirst()
                    .orElseThrow(() -> new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                            "primary-key column is not present in the table handle: " + keyColumn.getName()));
            primaryKeyColumns.add(keyHandle);
        }
        return new PrimaryKeyResolution(table.getId(), primaryIndex.getId(), List.copyOf(primaryKeyColumns));
    }

    private List<PixelsColumnHandle> resolvePrimaryKeyColumns(PixelsTableHandle tableHandle)
            throws MetadataException
    {
        return resolvePrimaryKeyResolution(tableHandle).columns();
    }

    private static List<PixelsUpdateExecutor.ResolvedPrimaryKey> resolvePrimaryKeyBatch(
            IndexService indexService,
            long tableId,
            long indexId,
            List<io.pixelsdb.pixels.index.IndexProto.IndexKey> lookupKeys)
    {
        try {
            List<PixelsUpdateExecutor.ResolvedPrimaryKey> existingRows = new ArrayList<>(lookupKeys.size());
            for (io.pixelsdb.pixels.index.IndexProto.ResolvePrimaryEntry entry :
                    indexService.resolvePrimaryEntries(tableId, indexId, lookupKeys, true)) {
                existingRows.add(new PixelsUpdateExecutor.ResolvedPrimaryKey(
                        entry.getIndexKey().getKey().toByteArray(), entry.getRowId()));
            }
            return existingRows;
        }
        catch (IndexException e) {
            throw new TrinoException(PixelsErrorCode.PIXELS_INVERTED_INDEX_ERROR,
                    "failed to resolve existing Pixels UPDATE primary keys", e);
        }
    }

    @Override
    public OptionalLong executeUpdate(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        if (!(tableHandle instanceof PixelsUpdateTableHandle updateHandle)) {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "Pixels UPDATE received an invalid update handle");
        }
        PixelsTableHandle pixelsTableHandle = updateHandle.getTableHandle();
        long totalStart = System.nanoTime();
        long metadataNanos = 0L;
        try {
            long tableId = updateHandle.getTableId();
            long indexId = updateHandle.getPrimaryIndexId();
            List<PixelsColumnHandle> primaryKeyColumns = updateHandle.getPrimaryKeyColumns();
            if (tableId <= 0 || indexId <= 0 || primaryKeyColumns.isEmpty()) {
                long metadataStart = System.nanoTime();
                PrimaryKeyResolution resolution = resolvePrimaryKeyResolution(pixelsTableHandle);
                metadataNanos = System.nanoTime() - metadataStart;
                tableId = resolution.tableId();
                indexId = resolution.indexId();
                primaryKeyColumns = resolution.columns();
            }
            final long resolvedTableId = tableId;
            final long resolvedIndexId = indexId;
            final List<PixelsColumnHandle> resolvedPrimaryKeyColumns = primaryKeyColumns;
            IndexService indexService = IndexServiceProvider.getService(IndexServiceProvider.ServiceMode.rpc);
            final long[] rpcNanos = {0L};
            final long[] rpcCount = {0L};
            final long[] requestBytes = {0L};
            final long[] requestBuildNanos = {0L};
            final String[] requestMode = {"shared"};
            PixelsUpdateExecutor.PrimaryKeyResolver primaryKeyResolver =
                    new PixelsUpdateExecutor.PrimaryKeyResolver()
                    {
                        @Override
                        public List<byte[]> resolveExisting(List<byte[]> primaryKeys)
                        {
                            List<PixelsUpdateExecutor.ResolvedPrimaryKey> rows = resolveExistingRows(primaryKeys);
                            List<byte[]> existingKeys = new ArrayList<>(rows.size());
                            for (PixelsUpdateExecutor.ResolvedPrimaryKey row : rows)
                            {
                                existingKeys.add(row.primaryKey());
                            }
                            return existingKeys;
                        }

                        @Override
                        public List<PixelsUpdateExecutor.ResolvedPrimaryKey> resolveExistingRows(
                                List<byte[]> primaryKeys)
                        {
                            if (primaryKeys.isEmpty()) {
                                return List.of();
                            }
                            List<PixelsUpdateExecutor.ResolvedPrimaryKey> existingRows =
                                    new ArrayList<>(primaryKeys.size());
                            List<List<io.pixelsdb.pixels.index.IndexProto.IndexKey>> batches = new ArrayList<>();
                            for (int offset = 0; offset < primaryKeys.size(); offset += PRIMARY_KEY_RESOLVE_BATCH_SIZE) {
                                int end = Math.min(primaryKeys.size(), offset + PRIMARY_KEY_RESOLVE_BATCH_SIZE);
                                List<io.pixelsdb.pixels.index.IndexProto.IndexKey> lookupKeys =
                                        new ArrayList<>(end - offset);
                                for (int i = offset; i < end; i++) {
                                    lookupKeys.add(io.pixelsdb.pixels.index.IndexProto.IndexKey.newBuilder()
                                            .setTableId(resolvedTableId)
                                            .setIndexId(resolvedIndexId)
                                            .setKey(ByteString.copyFrom(primaryKeys.get(i)))
                                            .setTimestamp(transHandle.getTimestamp())
                                            .build());
                                }
                                batches.add(lookupKeys);
                            }
                            int workerCount = Math.min(PRIMARY_KEY_RESOLVE_PARALLELISM, batches.size());
                            if (workerCount == 1) {
                                for (List<io.pixelsdb.pixels.index.IndexProto.IndexKey> batch : batches) {
                                    existingRows.addAll(resolvePrimaryKeyBatch(
                                            indexService, resolvedTableId, resolvedIndexId, batch));
                                }
                            }
                            else {
                                ExecutorService executor = Executors.newFixedThreadPool(workerCount);
                                try {
                                    // Keep futures in input order so rowSet order remains stable while
                                    // independent snapshot lookups overlap on the wire.
                                    List<Future<List<PixelsUpdateExecutor.ResolvedPrimaryKey>>> futures =
                                            new ArrayList<>(batches.size());
                                    for (List<io.pixelsdb.pixels.index.IndexProto.IndexKey> batch : batches) {
                                        futures.add(executor.submit(() -> resolvePrimaryKeyBatch(
                                                indexService, resolvedTableId, resolvedIndexId, batch)));
                                    }
                                    for (Future<List<PixelsUpdateExecutor.ResolvedPrimaryKey>> future : futures) {
                                        try {
                                            existingRows.addAll(future.get());
                                        }
                                        catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                            throw new TrinoException(PixelsErrorCode.PIXELS_INVERTED_INDEX_ERROR,
                                                    "interrupted while resolving existing Pixels UPDATE primary keys", e);
                                        }
                                        catch (ExecutionException e) {
                                            Throwable cause = e.getCause();
                                            if (cause instanceof TrinoException trinoException) {
                                                throw trinoException;
                                            }
                                            throw new TrinoException(PixelsErrorCode.PIXELS_INVERTED_INDEX_ERROR,
                                                    "failed to resolve existing Pixels UPDATE primary keys", cause);
                                        }
                                    }
                                }
                                finally {
                                    executor.shutdownNow();
                                }
                            }
                            return existingRows;
                        }
                    };
            PixelsUpdateExecutor.Result result = PixelsUpdateExecutor.executeWithMetrics(
                    updateHandle, resolvedPrimaryKeyColumns, new PixelsUpdateExecutor.TagIndex()
                    {
                        @Override
                        public void append(List<PixelsUpdateExecutor.TagUpdate> updates)
                        {
                            requestMode[0] = "regular";
                            appendRegular(updates);
                        }

                        @Override
                        public void appendShared(List<PixelsUpdateExecutor.TagUpdate> updates)
                        {
                            if (updates.isEmpty()) {
                                return;
                            }
                            List<byte[]> primaryKeys = updates.get(0).primaryKeys();
                            if (updates.stream().anyMatch(update -> update.primaryKeys() != primaryKeys)) {
                                append(updates);
                                return;
                            }
                            long requestStart = System.nanoTime();
                            try {
                                List<io.pixelsdb.pixels.index.IndexProto.SharedTagIndexValue> values =
                                        updates.stream()
                                                .map(update -> io.pixelsdb.pixels.index.IndexProto.SharedTagIndexValue
                                                        .newBuilder()
                                                        .setColumnName(update.columnName())
                                                        .setTag(ByteString.copyFrom(update.tag()))
                                                        .build())
                                                .toList();
                                io.pixelsdb.pixels.index.IndexProto.SharedTagIndexUpdate sharedUpdate =
                                        io.pixelsdb.pixels.index.IndexProto.SharedTagIndexUpdate.newBuilder()
                                                .setTransactionTimestamp(transHandle.getTimestamp())
                                                // Exact UPDATE resolves a unique primary-key row vector;
                                                // let the server reuse it across changed columns.
                                                .setPrimaryKeysAreUnique(true)
                                                .addAllPrimaryKeys(primaryKeys.stream()
                                                        .map(ByteString::copyFrom).toList())
                                                .addAllValues(values)
                                                .build();
                                io.pixelsdb.pixels.index.IndexProto.AppendSharedTagIndexEntriesRequest request =
                                        io.pixelsdb.pixels.index.IndexProto.AppendSharedTagIndexEntriesRequest
                                                .newBuilder()
                                                .setTableId(resolvedTableId)
                                                .setIndexId(resolvedIndexId)
                                                .addUpdates(sharedUpdate)
                                                .build();
                                requestBytes[0] += request.getSerializedSize();
                                requestBuildNanos[0] += System.nanoTime() - requestStart;
                                long rpcStart = System.nanoTime();
                                rpcCount[0]++;
                                indexService.appendSharedTagIndexEntries(
                                        resolvedTableId, resolvedIndexId, List.of(sharedUpdate));
                                rpcNanos[0] += System.nanoTime() - rpcStart;
                            }
                            catch (IndexException e) {
                                throw new TrinoException(PixelsErrorCode.PIXELS_INVERTED_INDEX_ERROR,
                                        "failed to append shared Pixels UPDATE tag index through IndexServer", e);
                            }
                        }

                        @Override
                        public void appendResolved(
                                List<PixelsUpdateExecutor.TagUpdate> updates,
                                List<PixelsUpdateExecutor.ResolvedPrimaryKey> rows)
                        {
                            if (updates.isEmpty() || rows.isEmpty())
                            {
                                return;
                            }
                            long requestStart = System.nanoTime();
                            try
                            {
                                // The row set is independent of input-key order. Sorting here makes
                                // the canonical DELTA_VARINT representation available for sparse
                                // exact-key predicates as well as contiguous ranges.
                                List<Long> rowIds = rows.stream()
                                        .map(PixelsUpdateExecutor.ResolvedPrimaryKey::rowId)
                                        .sorted()
                                        .toList();
                                long batchId = transHandle.getTransId();
                                io.pixelsdb.pixels.index.IndexProto.RowSet rowSet =
                                        UpdateBatchRowSetCodec.encode(batchId, rowIds);
                                io.pixelsdb.pixels.index.IndexProto.UpdateBatch.Builder batch =
                                        io.pixelsdb.pixels.index.IndexProto.UpdateBatch.newBuilder()
                                                .setTableId(resolvedTableId)
                                                .setIndexId(resolvedIndexId)
                                                .setBatchId(batchId)
                                                .setTransactionTimestamp(transHandle.getTimestamp())
                                                .setRowSet(rowSet);
                                for (PixelsUpdateExecutor.TagUpdate update : updates)
                                {
                                    batch.addValues(io.pixelsdb.pixels.index.IndexProto.UpdateBatchValue.newBuilder()
                                            .setColumnName(update.columnName())
                                            .setTag(ByteString.copyFrom(update.tag()))
                                            .build());
                                }
                                io.pixelsdb.pixels.index.IndexProto.UpdateBatch updateBatch = batch.build();
                                requestBytes[0] += updateBatch.getSerializedSize();
                                requestBuildNanos[0] += System.nanoTime() - requestStart;
                                long rpcStart = System.nanoTime();
                                rpcCount[0]++;
                                indexService.appendUpdateBatches(
                                        resolvedTableId, resolvedIndexId, List.of(updateBatch));
                                rpcNanos[0] += System.nanoTime() - rpcStart;
                                requestMode[0] = "update_batch";
                            }
                            catch (IndexException | IllegalArgumentException e)
                            {
                                throw new TrinoException(PixelsErrorCode.PIXELS_INVERTED_INDEX_ERROR,
                                        "failed to append shared Pixels UPDATE batch through IndexServer", e);
                            }
                        }

                        private void appendRegular(List<PixelsUpdateExecutor.TagUpdate> updates)
                        {
                            long requestStart = System.nanoTime();
                            try {
                                List<io.pixelsdb.pixels.index.IndexProto.TagIndexUpdate> requests =
                                        new ArrayList<>(updates.size());
                                for (PixelsUpdateExecutor.TagUpdate update : updates) {
                                    io.pixelsdb.pixels.index.IndexProto.TagIndexUpdate.Builder builder =
                                            io.pixelsdb.pixels.index.IndexProto.TagIndexUpdate.newBuilder()
                                                    .setColumnName(update.columnName())
                                                    .setTag(ByteString.copyFrom(update.tag()))
                                                    .setTransactionTimestamp(transHandle.getTimestamp());
                                    for (byte[] primaryKey : update.primaryKeys()) {
                                        builder.addPrimaryKeys(ByteString.copyFrom(primaryKey));
                                    }
                                    requests.add(builder.build());
                                }
                                io.pixelsdb.pixels.index.IndexProto.AppendTagIndexEntriesRequest request =
                                        io.pixelsdb.pixels.index.IndexProto.AppendTagIndexEntriesRequest.newBuilder()
                                                .setTableId(resolvedTableId)
                                                .setIndexId(resolvedIndexId)
                                                .addAllUpdates(requests)
                                                .build();
                                requestBytes[0] += request.getSerializedSize();
                                requestBuildNanos[0] += System.nanoTime() - requestStart;
                                long rpcStart = System.nanoTime();
                                rpcCount[0]++;
                                indexService.appendTagIndexEntries(
                                        resolvedTableId, resolvedIndexId, requests);
                                rpcNanos[0] += System.nanoTime() - rpcStart;
                            }
                            catch (IndexException e) {
                                throw new TrinoException(PixelsErrorCode.PIXELS_INVERTED_INDEX_ERROR,
                                        "failed to append Pixels UPDATE tag index through IndexServer", e);
                            }
                        }
                    }, primaryKeyResolver);
            logger.info("[PIXELS_UPDATE_METRIC] table=%s rows=%d mode=%s metadata_ms=%.3f encoding_ms=%.3f " +
                            "primary_key_resolve_ms=%.3f request_build_ms=%.3f rpc_count=%d request_bytes=%d rpc_ms=%.3f total_ms=%.3f",
                    pixelsTableHandle.getSchemaTableName(), result.updatedRows(),
                    requestMode[0],
                    nanosToMillis(metadataNanos), nanosToMillis(result.encodingNanos()),
                    nanosToMillis(result.primaryKeyResolveNanos()),
                    nanosToMillis(requestBuildNanos[0]), rpcCount[0], requestBytes[0],
                    nanosToMillis(rpcNanos[0]), nanosToMillis(System.nanoTime() - totalStart));
            return OptionalLong.of(result.updatedRows());
        }
        catch (MetadataException e) {
            throw new TrinoException(PixelsErrorCode.PIXELS_INVERTED_INDEX_ERROR,
                    "failed to execute Pixels UPDATE for " + pixelsTableHandle.getSchemaTableName(), e);
        }
    }

    private static PixelsTableHandle requirePixelsBaseTable(ConnectorTableHandle tableHandle)
    {
        if (!(tableHandle instanceof PixelsTableHandle pixelsTableHandle))
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "DML is only supported for a Pixels table");
        }
        if (pixelsTableHandle.getTableType() != Table.TableType.BASE)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "DML is only supported for a base Pixels table");
        }
        return pixelsTableHandle;
    }

    private static String summarizePrimaryKeyDomains(
            List<PixelsColumnHandle> primaryKeyColumns,
            Map<PixelsColumnHandle, Domain> domains)
    {
        List<String> summary = new ArrayList<>(primaryKeyColumns.size());
        for (PixelsColumnHandle column : primaryKeyColumns)
        {
            Domain domain = domains.get(column);
            long cardinality = domain == null ? -1L : PixelsUpdateExecutor.finitePrimaryKeyCardinality(domain);
            summary.add(column.getColumnName() + "=" + cardinality);
        }
        return String.join(",", summary);
    }

    static boolean isExactUpdateEligible(
            List<PixelsColumnHandle> primaryKeyColumns,
            Map<PixelsColumnHandle, Domain> domains)
    {
        return PixelsUpdateExecutor.isFinitePrimaryKeyConstraint(primaryKeyColumns, domains);
    }

    private static PixelsColumnHandle requirePixelsColumn(ColumnHandle columnHandle)
    {
        if (!(columnHandle instanceof PixelsColumnHandle pixelsColumnHandle))
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                    "DML contains a column handle that does not belong to Pixels");
        }
        return pixelsColumnHandle;
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        PixelsTableHandle tableHandle = (PixelsTableHandle) table;
        checkArgument(tableHandle.getConnectorId().equals(connectorId),
                "tableHandle is not for this connector");
        List<ColumnMetadata> columns;
        if (tableHandle.getColumns() != null)
        {
            List<PixelsColumnHandle> columnHandleList = tableHandle.getColumns();
            columns = columnHandleList.stream().map(PixelsColumnHandle::getColumnMetadata).collect(toImmutableList());
        } else
        {
            columns = getColumnsMetadata(tableHandle.getSchemaName(), tableHandle.getTableName());
        }
        if (tableHandle.getTableType() == Table.TableType.BASE)
        {
            Map<String, Object> properties = new HashMap<>();
            properties.put("storage", tableHandle.getStorageScheme().name());
            properties.put("paths", String.join(";", tableHandle.getStoragePaths()));
            return new ConnectorTableMetadata(
                    new SchemaTableName(tableHandle.getSchemaName(), tableHandle.getTableName()), columns, properties);
        } else
        {
            return new ConnectorTableMetadata(
                    new SchemaTableName(tableHandle.getSchemaName(), tableHandle.getTableName()), columns);
        }
    }

    private List<ColumnMetadata> getColumnsMetadata(String schemaName, String tableName)
    {
        List<PixelsColumnHandle> columnHandleList;
        try
        {
            columnHandleList = metadataProxy.getTableColumns(connectorId, transHandle.getTransId(), schemaName, tableName);
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
        return columnHandleList.stream().map(PixelsColumnHandle::getColumnMetadata)
                .collect(toList());
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        try
        {
            List<String> schemaNames;
            if (schemaName.isPresent())
            {
                schemaNames = ImmutableList.of(schemaName.get());
            } else
            {
                schemaNames = metadataProxy.getSchemaNames();
            }

            ImmutableList.Builder<SchemaTableName> builder = ImmutableList.builder();
            for (String schema : schemaNames)
            {
                /**
                 * PIXELS-179:
                 * Only try to get table names if the schema exists.
                 * 'show tables' in information_schema also invokes this method.
                 * In this case, information_schema does not exist in the metadata,
                 * we should return an empty list without throwing an exception.
                 * Presto will add the system tables by itself.
                 */
                if (metadataProxy.existSchema(schema))
                {
                    for (String table : metadataProxy.getTableNames(schema))
                    {
                        builder.add(new SchemaTableName(schema, table));
                    }
                }
            }
            return builder.build();
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        PixelsTableHandle pixelsTableHandle = (PixelsTableHandle) tableHandle;
        checkArgument(pixelsTableHandle.getConnectorId().equals(connectorId),
                "tableHandle is not for this connector");

        List<PixelsColumnHandle> columnHandleList;
        if (((PixelsTableHandle) tableHandle).getColumns() != null)
        {
            columnHandleList = ((PixelsTableHandle) tableHandle).getColumns();
        } else
        {
            try
            {
                columnHandleList = metadataProxy.getTableColumns(connectorId, transHandle.getTransId(),
                        pixelsTableHandle.getSchemaName(), pixelsTableHandle.getTableName());
            } catch (MetadataException e)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
            }
        }
        if (columnHandleList == null)
        {
            throw new TableNotFoundException(pixelsTableHandle.getSchemaTableName());
        }

        ImmutableMap.Builder<String, ColumnHandle> columnHandles = ImmutableMap.builder();
        for (PixelsColumnHandle column : columnHandleList)
        {
            columnHandles.put(column.getColumnName(), column);
        }
        return columnHandles.build();
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session,
                                                                       SchemaTablePrefix prefix)
    {
        requireNonNull(prefix, "prefix is null");
        ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>> columns = ImmutableMap.builder();
        if (prefix.getSchema().isPresent())
        {
            SchemaTableName tableName = new SchemaTableName(prefix.getSchema().get(), prefix.getTable().get());
            try
            {
                /**
                 * PIXELS-183:
                 * Return an empty result if the table does not exist.
                 * This is possible when reading the content of information_schema tables.
                 */
                if (metadataProxy.existTable(tableName.getSchemaName(), tableName.getTableName()))
                {
                    columns.put(tableName, getColumnsMetadata(tableName.getSchemaName(), tableName.getTableName()));
                }
            } catch (MetadataException e)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
            }
        }
        return columns.build();
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle,
                                            ColumnHandle columnHandle)
    {
        if (columnHandle instanceof PixelsRowIdColumnHandle)
        {
            return ((PixelsRowIdColumnHandle) columnHandle).getColumnMetadata();
        }
        return ((PixelsColumnHandle) columnHandle).getColumnMetadata();
    }

    @Override
    public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, SaveMode saveMode)
    {
        transHandle.markWriteOperation();
        SchemaTableName schemaTableName = tableMetadata.getTable();
        String schemaName = schemaTableName.getSchemaName();
        String tableName = schemaTableName.getTableName();
        String storage = (String) tableMetadata.getProperties().get(STORAGE);
        String paths = (String) tableMetadata.getProperties().get(PATHS);
        String pks = (String) tableMetadata.getProperties().get(PRIMARY_KEY);
        String pkScheme = (String) tableMetadata.getProperties().get(PRIMARY_KEY_SCHEME);
        List<String> pkColNames = null;
        if (storage == null)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_QUERY_PARSING_ERROR,
                    "Table must be created with the property 'storage'.");
        }
        if (paths == null)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_QUERY_PARSING_ERROR,
                    "Table must be created with the property 'paths'.");
        }
        if (!Storage.Scheme.isValid(storage))
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_QUERY_PARSING_ERROR,
                    "Unsupported storage scheme '" + storage + "'.");
        }

        if (pks != null && !pks.isEmpty())
        {
            pkColNames = Arrays.asList(pks.split(","));
            if (pkScheme == null)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_QUERY_PARSING_ERROR,
                        "Index scheme must be specified with the property 'pk_scheme' when creating a primary key.");
            }
        }

        Storage.Scheme storageScheme = Storage.Scheme.from(storage);
        String[] basePathUris = paths.split(";");
        for (int i = 0; i < basePathUris.length; ++i)
        {
            Storage.Scheme scheme = Storage.Scheme.fromPath(basePathUris[i]);
            if (scheme == null)
            {
                basePathUris[i] = storageScheme + "://" + basePathUris[i];
            } else if (scheme != storageScheme)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_QUERY_PARSING_ERROR,
                        "The storage schemes in 'paths' are inconsistent with 'storage'.");
            }
            if (!basePathUris[i].endsWith("/"))
            {
                basePathUris[i] = basePathUris[i] + "/";
            }
        }
        List<Column> columns = new ArrayList<>();
        for (ColumnMetadata columnMetadata : tableMetadata.getColumns())
        {
            Column column = new Column();
            column.setName(columnMetadata.getName());
            // columnMetadata.getType().getDisplayName(); is the same as
            // columnMetadata.getType().getTypeSignature().toString();
            column.setType(columnMetadata.getType().getDisplayName());
            // column size is set to 0 when the table is just created.
            column.setSize(0);
            columns.add(column);
        }
        try
        {
            boolean res = this.metadataProxy.createTable(schemaName, tableName, storageScheme,
                    Arrays.asList(basePathUris), columns);
            if (!res && saveMode != SaveMode.IGNORE)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "Table '" + schemaTableName + "' might already exist, failed to create it.");
            }
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }

        if (pkColNames != null && !pkColNames.isEmpty())
        {
            try
            {
                MetadataService metadataService = this.metadataProxy.getMetadataService();
                io.pixelsdb.pixels.common.metadata.domain.Table table = metadataService.getTable(schemaName, tableName);
                List<Column> pixelsColumns = metadataService.getColumns(schemaName, tableName, false);
                Layout layout = metadataService.getLatestLayout(schemaName, tableName);
                String keyColumnsString = getKeyColumnsString(pkColNames, pixelsColumns, schemaTableName);
                MetadataProto.SinglePointIndex.Builder singlePointIndexbuilder = MetadataProto.SinglePointIndex.newBuilder();
                singlePointIndexbuilder
                        .setKeyColumns(keyColumnsString)
                        .setPrimary(true)
                        .setUnique(true)
                        .setIndexScheme(pkScheme)
                        .setTableId(table.getId())
                        .setSchemaVersionId(layout.getSchemaVersionId());
                SinglePointIndex singlePointIndex = new SinglePointIndex(singlePointIndexbuilder.build());
                metadataService.createSinglePointIndex(singlePointIndex);
            } catch (MetadataException | JsonProcessingException e)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "Table '" + schemaTableName + "' can't create primary index: '" + pks);
            }
        }
    }

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        transHandle.markWriteOperation();
        PixelsTableHandle pixelsTableHandle = (PixelsTableHandle) tableHandle;
        String schemaName = pixelsTableHandle.getSchemaName();
        String tableName = pixelsTableHandle.getTableName();

        try
        {
            this.metadataProxy.dropPrimaryIndex(schemaName, tableName);
            boolean res = this.metadataProxy.dropTable(schemaName, tableName);
            if (!res)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "Table " + schemaName + "." + tableName + " does not exist.");
            }
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName,
                             Map<String, Object> properties, TrinoPrincipal _owner)
    {
        transHandle.markWriteOperation();
        try
        {
            boolean res = this.metadataProxy.createSchema(schemaName);
            if (!res)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "Schema " + schemaName + " already exists.");
            }
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
    {
        transHandle.markWriteOperation();
        if (cascade)
        {
            try
            {
                boolean res = this.metadataProxy.dropSchema(schemaName);
                if (!res)
                {
                    throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                            "Schema " + schemaName + " does not exist.");
                }
            } catch (MetadataException e)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
            }
        } else
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, "drop schema non-cascade is not supported");
        }
    }

    @Override
    public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(
            ConnectorSession session, ConnectorTableHandle handle, long limit)
    {
        return ConnectorMetadata.super.applyLimit(session, handle, limit);
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(
            ConnectorSession session, ConnectorTableHandle handle, Constraint constraint)
    {
        PixelsTableHandle tableHandle = (PixelsTableHandle) handle;
        TupleDomain<PixelsColumnHandle> oldDomain = tableHandle.getConstraint();
        TupleDomain<PixelsColumnHandle> newDomain = oldDomain.intersect(constraint.getSummary()
                .transformKeys(PixelsColumnHandle.class::cast));
        boolean indexUpdateLookup = isFinitePrimaryKeyConstraint(tableHandle, newDomain);
        if (transHandle.getExecutorType() != ExecutorType.CF && !indexUpdateLookup)
        {
            // Keep the original MPP behavior except for exact primary-key UPDATE lookups.
            return Optional.empty();
        }
        TupleDomain<ColumnHandle> remainingFilter;

        if (newDomain.isNone())
        {
            // all is the default constraint.
            remainingFilter = TupleDomain.all();
        } else
        {
            remainingFilter = TupleDomain.withColumnDomains(new HashMap<>());
        }

        if (oldDomain.equals(newDomain))
        {
            // returns empty means reject filter push down.
            logger.debug("[filter push down is rejected on " + newDomain.toString(session) + "]");
            return Optional.empty();
        }

        tableHandle = new PixelsTableHandle(tableHandle.getConnectorId(),
                tableHandle.getSchemaName(), tableHandle.getTableName(),
                tableHandle.getTableAlias(), tableHandle.getColumns(), newDomain,
                tableHandle.getTableType(), tableHandle.getJoinHandle(),
                tableHandle.getAggrHandle(), tableHandle.getStorageScheme(), tableHandle.getStoragePaths());

        // pushing down without statistics pre-calculation.
        logger.debug("filter push down on " + newDomain.toString(session));
        return Optional.of(new ConstraintApplicationResult<>(
                tableHandle, remainingFilter, constraint.getExpression(), false));
    }

    private boolean isFinitePrimaryKeyConstraint(
            PixelsTableHandle tableHandle, TupleDomain<PixelsColumnHandle> constraint)
    {
        if (constraint.isNone() || constraint.getDomains().isEmpty()) {
            return false;
        }
        try {
            Map<PixelsColumnHandle, Domain> domains = constraint.getDomains().orElseThrow();
            io.pixelsdb.pixels.common.metadata.domain.Table table = metadataProxy.getMetadataService()
                    .getTable(tableHandle.getSchemaName(), tableHandle.getTableName());
            SinglePointIndex index = metadataProxy.getMetadataService().getPrimaryIndex(table.getId());
            if (index == null || index.getKeyColumns() == null ||
                    domains.size() != index.getKeyColumns().getKeyColumnIds().size()) {
                return false;
            }
            List<Column> columns = metadataProxy.getMetadataService().getColumns(
                    tableHandle.getSchemaName(), tableHandle.getTableName(), false);
            List<PixelsColumnHandle> primaryKeyColumns = new ArrayList<>();
            for (Integer keyColumnId : index.getKeyColumns().getKeyColumnIds())
            {
                Optional<Column> column = columns.stream()
                        .filter(item -> item.getId() == keyColumnId)
                        .findFirst();
                if (column.isEmpty())
                {
                    return false;
                }
                Optional<PixelsColumnHandle> handle = tableHandle.getColumns().stream()
                        .filter(item -> item.getColumnName().equalsIgnoreCase(column.get().getName()))
                        .findFirst();
                if (handle.isEmpty())
                {
                    return false;
                }
                primaryKeyColumns.add(handle.get());
            }
            return isExactUpdateEligible(primaryKeyColumns, domains);
        }
        catch (MetadataException | RuntimeException e) {
            return false;
        }
    }

    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session, ConnectorTableHandle handle, List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        PixelsTableHandle tableHandle = (PixelsTableHandle) handle;

        if (assignments.values().stream().anyMatch(PixelsRowIdColumnHandle.class::isInstance))
        {
            // The row id is an analyzer-only handle for index-backed UPDATEs.
            // It is not a physical Pixels column and must not enter projection pushdown.
            return Optional.empty();
        }

        List<PixelsColumnHandle> newColumns = assignments.values().stream()
                .map(PixelsColumnHandle.class::cast).collect(toImmutableList());
        List<PixelsColumnHandle> tableColumns = tableHandle.getColumns();

        Set<PixelsColumnHandle> newColumnSet = ImmutableSet.copyOf(newColumns);
        Set<PixelsColumnHandle> tableColumnSet = ImmutableSet.copyOf(tableColumns);
        if (newColumnSet.equals(tableColumnSet))
        {
            logger.debug("[projection push down is rejected]");
            return Optional.empty();
        }

        verify(tableColumnSet.containsAll(newColumnSet),
                "applyProjection called with columns %s and some are not available in existing query: %s",
                newColumnSet, tableColumnSet);

        logger.debug("projection push down on table " + tableHandle.getTableName());
        return Optional.of(new ProjectionApplicationResult<>(
                new PixelsTableHandle(connectorId, tableHandle.getSchemaName(),
                        tableHandle.getTableName(), tableHandle.getTableAlias(),
                        newColumns, tableHandle.getConstraint(), tableHandle.getTableType(),
                        tableHandle.getJoinHandle(), tableHandle.getAggrHandle(),
                        tableHandle.getStorageScheme(), tableHandle.getStoragePaths()),
                projections,
                assignments.entrySet().stream().map(assignment -> new Assignment(
                        assignment.getKey(), assignment.getValue(),
                        ((PixelsColumnHandle) assignment.getValue()).getColumnType()
                )).collect(toImmutableList()),
                false)); // pushing down without statistics pre-calculation.
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table)
    {
        TableStatistics.Builder tableStatBuilder = TableStatistics.builder();
        PixelsTableHandle tableHandle = (PixelsTableHandle) table;
        try
        {
            // PIXELS-423: Trino may try to get statistics on synthetic tables, for example on tpch-q7.
            if (!metadataProxy.existTable(tableHandle.getSchemaName(), tableHandle.getTableName()))
            {
                return TableStatistics.empty();
            }
        } catch (MetadataException e)
        {
            logger.error(e, "failed to check existence of '" +
                    tableHandle.getSchemaTableName() + "' through metadata service");
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
        List<Column> columns = metadataProxy.getColumnStatistics(
                transHandle.getTransId(), tableHandle.getSchemaName(), tableHandle.getTableName());
        requireNonNull(columns, "columns is null");
        Map<String, Column> columnMap = new HashMap<>(columns.size());
        for (Column column : columns)
        {
            columnMap.put(column.getName(), column);
        }

        try
        {
            long rowCount = metadataProxy.getTable(
                    transHandle.getTransId(), tableHandle.getSchemaName(), tableHandle.getTableName()).getRowCount();
            tableStatBuilder.setRowCount(Estimate.of(rowCount));
            logger.debug("table '" + tableHandle.getTableName() + "' row count: " + rowCount);
        } catch (MetadataException e)
        {
            logger.error(e, "failed to get table from metadata service");
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }

        for (PixelsColumnHandle columnHandle : tableHandle.getColumns())
        {
            ColumnStatistics.Builder columnStatsBuilder = ColumnStatistics.builder();
            Column column = columnMap.get(columnHandle.getColumnName());
            columnStatsBuilder.setDataSize(Estimate.of(column.getSize()));
            columnStatsBuilder.setNullsFraction(Estimate.of(column.getNullFraction()));
            columnStatsBuilder.setDistinctValuesCount(Estimate.of(column.getCardinality()));
            try
            {
                TypeDescription pixelsType = metadataProxy.parsePixelsType(columnHandle.getColumnType());
                ByteBuffer statsBytes = column.getRecordStats().slice();
                if (statsBytes != null && statsBytes.remaining() > 0)
                {
                    PixelsProto.ColumnStatistic columnStatsPb = PixelsProto.ColumnStatistic.parseFrom(statsBytes);
                    StatsRecorder statsRecorder = StatsRecorder.create(pixelsType, columnStatsPb);
                    if (statsRecorder instanceof RangeStats<?> rangeStats)
                    {
                        /**
                         * When needed, we can also get a general range stats like this:
                         * GeneralRangeStats rangeStats = StatsRecorder.toGeneral(pixelsType, (RangeStats<?>) statsRecorder);
                         * The double min/max in general range stats is the readable representation of the min/max value.
                         */
                        logger.debug(column.getName() + " column range: {min:" + rangeStats.getMinimum() + ", max:" +
                                rangeStats.getMaximum() + ", hasMin:" + rangeStats.hasMinimum() +
                                ", hasMax:" + rangeStats.hasMaximum() + "}");
                        columnStatsBuilder.setRange(DoubleRange.from(columnHandle.getColumnType(),
                                rangeStats.getMinimum(), rangeStats.getMaximum()));
                    }
                }
            } catch (InvalidProtocolBufferException e)
            {
                logger.error(e, "failed to parse record statistics from protobuf object");
            }
            tableStatBuilder.setColumnStatistics(columnHandle, columnStatsBuilder.build());
        }

        return tableStatBuilder.build();
    }

    @Override
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session, ConnectorTableHandle handle, List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments, List<List<ColumnHandle>> groupingSets)
    {
        if (transHandle.getExecutorType() != ExecutorType.CF)
        {
            return Optional.empty();
        }

        checkArgument(!groupingSets.isEmpty(), "group sets is empty");

        if (groupingSets.size() > 1)
        {
            logger.debug("[aggregation push down is rejected: not support multi-grouping-sets]");
            return Optional.empty();
        }

        PixelsTableHandle tableHandle = (PixelsTableHandle) handle;

        if (tableHandle.getTableType() != Table.TableType.BASE)
        {
            // TODO: support aggregation on joined table.
            logger.debug("[aggregation push down is rejected: not support aggregation on joined table]");
            return Optional.empty();
        }

        logger.debug("aggregation push down on: " + tableHandle.getSchemaName() + "." + tableHandle.getTableName());

        ImmutableList.Builder<PixelsColumnHandle> newColumnsBuilder = ImmutableList.builder();
        ImmutableList.Builder<ConnectorExpression> projections = ImmutableList.builder();
        ImmutableList.Builder<Assignment> resultAssignments = ImmutableList.builder();
        ImmutableList.Builder<PixelsColumnHandle> aggrColumns = ImmutableList.builder();
        ImmutableList.Builder<PixelsColumnHandle> aggrResultColumns = ImmutableList.builder();
        ImmutableList.Builder<FunctionType> aggrFunctionTypes = ImmutableList.builder();

        List<PixelsColumnHandle> groupKeyColumns = groupingSets.get(0).stream()
                .map(PixelsColumnHandle.class::cast).collect(toImmutableList());

        if (groupKeyColumns == null || groupKeyColumns.isEmpty())
        {
            // TODO: support aggregation without group keys.
            logger.debug("[aggregation push down is rejected: not support aggregation without group keys]");
            return Optional.empty();
        }

        List<PixelsColumnHandle> tableColumns = tableHandle.getColumns();

        Set<PixelsColumnHandle> columnSet = ImmutableSet.copyOf(tableColumns);

        int logicalOrdinal = 0;

        for (PixelsColumnHandle groupKey : groupKeyColumns)
        {
            checkArgument(columnSet.contains(groupKey),
                    "grouping key %s is not included in the table columns: %s",
                    groupKey, tableColumns);
            newColumnsBuilder.add(groupKey);
        }
        if (aggregates.isEmpty())
        {
            logger.debug("[aggregation push down is rejected: no aggregation functions]");
            return Optional.empty();
        }

        for (AggregateFunction aggregate : aggregates)
        {
            if (aggregate.getFilter().isPresent())
            {
                logger.debug("[aggregation push down is rejected: filter on aggregate is not supported]");
                return Optional.empty();
            }
            if (aggregate.isDistinct())
            {
                logger.debug("[aggregation push down is rejected: distinct on aggregate is not supported]");
                return Optional.empty();
            }
            if (!aggregate.getSortItems().isEmpty())
            {
                logger.debug("[aggregation push down is rejected: sort on aggregate is not supported]");
                return Optional.empty();
            }
            if (aggregate.getArguments().size() != 1)
            {
                logger.debug("[aggregation push down is rejected: multi-column aggregation with '" +
                        aggregate.getArguments().size() + "' arguments is not supported]");
                return Optional.empty();
            }
            if (!FunctionType.isSupported(aggregate.getFunctionName()))
            {
                logger.debug("[aggregation push down is rejected: function type '" +
                        aggregate.getFunctionName() + ". is not supported]");
                return Optional.empty();
            }
            ConnectorExpression aggrArgument = aggregate.getArguments().get(0);
            Optional<PixelsColumnHandle> aggrColumn = getVariableColumnHandle(assignments, aggrArgument);
            if (aggrColumn.isEmpty())
            {
                logger.debug("[aggregation push down is rejected: aggregate argument is not a single column]");
                return Optional.empty();
            }
            aggrColumns.add(aggrColumn.get());
            String newColumnName = aggregate.getFunctionName() + "_" + aggrColumn.get().getColumnName() + "_"
                    + UUID.randomUUID().toString().replace("-", "");
            TypeDescription pixelsType = metadataProxy.parsePixelsType(aggregate.getOutputType());
            PixelsColumnHandle newColumn = aggrColumn.get().toBuilder()
                    .setColumnName(newColumnName).setColumnAlias(newColumnName)
                    .setColumnType(aggregate.getOutputType()).setTypeCategory(pixelsType.getCategory())
                    .setColumnComment("synthetic").setLogicalOrdinal(logicalOrdinal++).build();
            newColumnsBuilder.add(newColumn);
            aggrResultColumns.add(newColumn);
            aggrFunctionTypes.add(FunctionType.fromName(aggregate.getFunctionName()));
            projections.add(new Variable(newColumn.getColumnName(), newColumn.getColumnType()));
            resultAssignments.add(new Assignment(newColumn.getColumnName(), newColumn, newColumn.getColumnType()));
        }

        List<PixelsColumnHandle> newColumns = newColumnsBuilder.build();

        PixelsAggrHandle aggrHandle = new PixelsAggrHandle(aggrColumns.build(), aggrResultColumns.build(),
                groupKeyColumns, newColumns, aggrFunctionTypes.build(), tableHandle);

        String newSchemaName = "aggregate_" + UUID.randomUUID().toString().replace("-", "");
        String newTableName = "aggregate_" + tableHandle.getTableName();
        PixelsTableHandle newHandle = new PixelsTableHandle(
                connectorId, newSchemaName, newTableName, newTableName, newColumns,
                TupleDomain.all(), Table.TableType.AGGREGATED,
                null, aggrHandle, null, null);

        return Optional.of(new AggregationApplicationResult<>(newHandle, projections.build(),
                resultAssignments.build(), ImmutableMap.of(), false));
    }

    @Override
    public Optional<JoinApplicationResult<ConnectorTableHandle>> applyJoin(
            ConnectorSession session, JoinType joinType,
            ConnectorTableHandle left, ConnectorTableHandle right,
            List<JoinCondition> joinConditions,
            Map<String, ColumnHandle> leftAssignments,
            Map<String, ColumnHandle> rightAssignments,
            JoinStatistics statistics)
    {
        if (transHandle.getExecutorType() != ExecutorType.CF)
        {
            return Optional.empty();
        }

        PixelsTableHandle leftTable = (PixelsTableHandle) left;
        PixelsTableHandle rightTable = (PixelsTableHandle) right;
        logger.debug("join push down: left=" + leftTable.getTableName() +
                ", right=" + rightTable.getTableName());

        if ((leftTable.getTableType() != Table.TableType.BASE && leftTable.getTableType() != Table.TableType.JOINED) ||
                (rightTable.getTableType() != Table.TableType.BASE && rightTable.getTableType() != Table.TableType.JOINED))
        {
            logger.debug("[join push down is rejected: only base or joined tables are currently supported in join].");
            return Optional.empty();
        }

        // get the join keys.
        ImmutableList.Builder<PixelsColumnHandle> leftKeyColumns =
                ImmutableList.builderWithExpectedSize(joinConditions.size());
        ImmutableList.Builder<PixelsColumnHandle> rightKeyColumns =
                ImmutableList.builderWithExpectedSize(joinConditions.size());
        for (JoinCondition joinCondition : joinConditions)
        {
            if (joinCondition.getOperator() != JoinCondition.Operator.EQUAL)
            {
                logger.debug("[join push down is rejected for not supporting non-equal join].");
                return Optional.empty();
            }
            Optional<PixelsColumnHandle> leftKeyColumn = getVariableColumnHandle(
                    leftAssignments, joinCondition.getLeftExpression());
            Optional<PixelsColumnHandle> rightKeyColumn = getVariableColumnHandle(
                    rightAssignments, joinCondition.getRightExpression());
            if (leftKeyColumn.isEmpty() || rightKeyColumn.isEmpty())
            {
                logger.debug("[join push down is rejected for failed to parse join conditions].");
                return Optional.empty();
            }
            leftKeyColumns.add(leftKeyColumn.get());
            rightKeyColumns.add(rightKeyColumn.get());
        }

        // get the join type.
        io.pixelsdb.pixels.executor.join.JoinType pixelsJoinType;
        switch (joinType)
        {
            case INNER:
                pixelsJoinType = io.pixelsdb.pixels.executor.join.JoinType.EQUI_INNER;
                break;
            case LEFT_OUTER:
                pixelsJoinType = io.pixelsdb.pixels.executor.join.JoinType.EQUI_LEFT;
                break;
            case RIGHT_OUTER:
                pixelsJoinType = io.pixelsdb.pixels.executor.join.JoinType.EQUI_RIGHT;
                break;
            case FULL_OUTER:
                pixelsJoinType = io.pixelsdb.pixels.executor.join.JoinType.EQUI_FULL;
                break;
            default:
                // We only support the above types of joins.
                logger.debug("[join push down is rejected for unsupported join type (" + joinType + ")]");
                return Optional.empty();
        }

        // generate the joinedColumns and new left/right column handles.
        int logicalOrdinal = 0;
        ImmutableMap.Builder<ColumnHandle, ColumnHandle> newLeftColumnsBuilder = ImmutableMap.builder();
        ImmutableList.Builder<PixelsColumnHandle> joinedColumns = ImmutableList.builder();
        for (PixelsColumnHandle column : leftTable.getColumns())
        {
            PixelsColumnHandle newColumn = column.toBuilder().setLogicalOrdinal(logicalOrdinal++).build();
            newLeftColumnsBuilder.put(column, newColumn);
            joinedColumns.add(newColumn);
        }
        ImmutableMap.Builder<ColumnHandle, ColumnHandle> newRightColumnsBuilder = ImmutableMap.builder();
        for (PixelsColumnHandle column : rightTable.getColumns())
        {
            PixelsColumnHandle newColumn = column.toBuilder().setLogicalOrdinal(logicalOrdinal++).build();
            newRightColumnsBuilder.put(column, newColumn);
            joinedColumns.add(newColumn);
        }

        // setup schema and table names.
        String schemaName = "join_" + UUID.randomUUID().toString().replace("-", "");
        String tableName = leftTable.getTableName() + "_join_" + rightTable.getTableName();

        // create the join handle.
        PixelsJoinHandle joinHandle = new PixelsJoinHandle(
                leftTable, leftKeyColumns.build(), rightTable, rightKeyColumns.build(), pixelsJoinType);

        PixelsTableHandle joinedTableHandle = new PixelsTableHandle(
                connectorId, schemaName, tableName, tableName, joinedColumns.build(), TupleDomain.all(),
                Table.TableType.JOINED, joinHandle, null, null, null);

        return Optional.of(new JoinApplicationResult<>(
                joinedTableHandle,
                newLeftColumnsBuilder.build(),
                newRightColumnsBuilder.build(),
                false));
    }

    @Override
    public void validateScan(ConnectorSession session, ConnectorTableHandle handle)
    {
        ConnectorMetadata.super.validateScan(session, handle);
    }

    @Override
    public void createView(ConnectorSession session, SchemaTableName viewName,
                           ConnectorViewDefinition definition, Map<String, Object> viewProperties, boolean replace)
    {
        transHandle.markWriteOperation();
        /**
         * Issue #6:
         * API change in Trino 315 https://trino.io/docs/current/release/release-315.html:
         * Allow connectors to provide view definitions. ConnectorViewDefinition now contains the real view definition
         * rather than an opaque blob. Connectors that support view storage can use the JSON representation of that
         * class as a stable storage format. The JSON representation is the same as the previous opaque blob, thus
         * all existing view definitions will continue to work. (https://github.com/trinodb/trino/pull/976)
         */
        String viewData = ViewCodec.toJson(definition);
        try
        {
            boolean res = this.metadataProxy.createView(
                    viewName.getSchemaName(), viewName.getTableName(), viewData, replace);
            if (!res)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "Failed to create view '" + viewName + "'.");
            }
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }

    @Override
    public void dropView(ConnectorSession session, SchemaTableName viewName)
    {
        transHandle.markWriteOperation();
        try
        {
            boolean res = this.metadataProxy.dropView(viewName.getSchemaName(), viewName.getTableName());
            if (!res)
            {
                throw new TrinoException(PixelsErrorCode.PIXELS_SQL_EXECUTE_ERROR,
                        "View '" + viewName.getSchemaName() + "." + viewName.getTableName() + "' does not exist.");
            }
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }

    @Override
    public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> schemaName)
    {
        try
        {
            List<String> schemaNames;
            if (schemaName.isPresent())
            {
                schemaNames = ImmutableList.of(schemaName.get());
            } else
            {
                schemaNames = metadataProxy.getSchemaNames();
            }

            ImmutableList.Builder<SchemaTableName> builder = ImmutableList.builder();
            for (String schema : schemaNames)
            {
                /**
                 * PIXELS-194:
                 * Only try to get view names if the schema exists.
                 * 'show tables' in information_schema also invokes this method.
                 * In this case, information_schema does not exist in the metadata,
                 * we should return an empty list without throwing an exception.
                 * Presto will add the system tables by itself.
                 */
                if (metadataProxy.existSchema(schema))
                {
                    for (String table : metadataProxy.getViewNames(schema))
                    {
                        builder.add(new SchemaTableName(schema, table));
                    }
                }
            }
            return builder.build();
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
    {
        try
        {
            /**
             * Issue #6:
             * getView is called to check view existence when creating the view, therefore, it should
             * not throw exception if the view does not exist.
             */
            View view = metadataProxy.getView(viewName.getSchemaName(), viewName.getTableName(), true);
            if (view != null)
            {
                return Optional.of(ViewCodec.fromJson(view.getData()));
            }
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
        return Optional.empty();
    }

    /**
     * Gets the definitions of views, possibly filtered by schema.
     * This optional method may be implemented by connectors that can support fetching
     * view data in bulk. It is used to implement {@code information_schema.views}.
     *
     * @param session      the connector session.
     * @param filterSchema get all the views in the connector if not present.
     */
    @Override
    public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> filterSchema)
    {
        ImmutableMap.Builder<SchemaTableName, ConnectorViewDefinition> builder = ImmutableMap.builder();
        try
        {
            if (filterSchema.isPresent())
            {
                String schemaName = filterSchema.get();
                if (this.metadataProxy.existSchema(schemaName))
                {
                    /**
                     * PIXELS-194:
                     * Only try to get views if the schema exists.
                     * Otherwise, return an empty set, which is required by Presto
                     * when reading the content of information_schema tables.
                     */
                    List<View> views = this.metadataProxy.getViews(schemaName);
                    for (View view : views)
                    {
                        SchemaTableName stName = new SchemaTableName(schemaName, view.getName());
                        builder.put(stName, ViewCodec.fromJson(view.getData()));
                    }
                }
            } else
            {
                /**
                 * Issue #6:
                 * Get all the views in Pixels if filterSchema is not present.
                 */
                for (String schemaName : metadataProxy.getSchemaNames())
                {
                    for (View view : metadataProxy.getViews(schemaName))
                    {
                        SchemaTableName stName = new SchemaTableName(schemaName, view.getName());
                        builder.put(stName, ViewCodec.fromJson(view.getData()));
                    }
                }
            }
            return builder.build();
        } catch (MetadataException e)
        {
            throw new TrinoException(PixelsErrorCode.PIXELS_METADATA_ERROR, e);
        }
    }
}
