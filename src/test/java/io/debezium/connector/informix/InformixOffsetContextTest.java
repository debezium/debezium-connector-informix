/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.informix;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.source.snapshot.incremental.AbstractIncrementalSnapshotContext;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.relational.TableId;

/**
 * Unit tests for {@link InformixOffsetContext}.
 */
public class InformixOffsetContextTest {

    private InformixConnectorConfig connectorConfig;

    @BeforeEach
    public void beforeEach() {
        connectorConfig = new InformixConnectorConfig(Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "server1")
                .with(InformixConnectorConfig.DATABASE_NAME, "testdb")
                .build());
    }

    @Test
    @FixFor("debezium/dbz#3392")
    public void shouldKeepIncrementalSnapshotStateInOffsetOfIncrementalSnapshotEvents() {
        final InformixOffsetContext offsetContext = new InformixOffsetContext(
                connectorConfig,
                TxLogPosition.valueOf(Lsn.of(300L), Lsn.of(200L), Lsn.of(100L)),
                null,
                true);

        @SuppressWarnings("unchecked")
        final IncrementalSnapshotContext<TableId> incrementalSnapshotContext = (IncrementalSnapshotContext<TableId>) offsetContext
                .getIncrementalSnapshotContext();
        incrementalSnapshotContext.addDataCollectionNamesToSnapshot("correlation-1", List.of("testdb.informix.a"), List.of(), "");

        // The offset of the events of an incremental snapshot window, emitted while the snapshot type is INCREMENTAL
        offsetContext.incrementalSnapshotEvents();
        final Map<String, Object> offset = new HashMap<>(offsetContext.getOffset());
        offsetContext.postSnapshotCompletion();

        assertThat(offset).containsKey(AbstractIncrementalSnapshotContext.INCREMENTAL_SNAPSHOT_KEY + "_collections");
        assertThat(offset).containsEntry(AbstractSourceInfo.SNAPSHOT_KEY, "INCREMENTAL");
        assertThat(offset).containsEntry(SourceInfo.COMMIT_LSN_KEY, "300");
        assertThat(offset).containsEntry(SourceInfo.CHANGE_LSN_KEY, "200");
        assertThat(offset).containsEntry(SourceInfo.BEGIN_LSN_KEY, "100");

        // A restart from that offset must resume the incremental snapshot at the same stream position
        final InformixOffsetContext loaded = new InformixOffsetContext.Loader(connectorConfig).load(offset);
        assertThat(loaded.getIncrementalSnapshotContext().snapshotRunning()).isTrue();
        assertThat(loaded.getChangePosition()).isEqualTo(TxLogPosition.valueOf(Lsn.of(300L), Lsn.of(200L), Lsn.of(100L)));
        assertThat(loaded.getSnapshot()).isEmpty();
    }
}
