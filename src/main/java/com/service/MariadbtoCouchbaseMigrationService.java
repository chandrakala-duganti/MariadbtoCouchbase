package com.service;

import com.model.Relationship;
import com.couchbase.client.java.kv.InsertOptions;
import com.couchbase.client.java.kv.ReplaceOptions;
import com.couchbase.client.java.kv.UpsertOptions;
import com.couchbase.client.core.error.DocumentExistsException;
import com.couchbase.client.core.error.DocumentNotFoundException;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.kv.UpsertOptions;
import com.couchbase.client.core.error.DocumentNotFoundException;
import com.dto.MariadbConnectionRequestDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;
import com.couchbase.client.core.error.TimeoutException;
import com.couchbase.client.core.error.TemporaryFailureException;
import com.couchbase.client.core.error.CouchbaseException;
import com.dto.MigrationCheckpointEntity;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;


import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.UUID;
import java.util.Date;
import com.couchbase.client.java.kv.GetResult;

@Service
public class MariadbtoCouchbaseMigrationService {
    private static final Logger logger = LoggerFactory.getLogger(MariadbtoCouchbaseMigrationService.class);

    private static final int BATCH_SIZE = 1000;
    private static final int THREAD_POOL_SIZE = 32;
    private static final int BULK_INSERT_SIZE = 500;
    private static final int BULK_INSERT_THREADS = 4;

    private static final int MAX_RETRY_ATTEMPTS = 2;
    private static final int DEFAULT_TIMEOUT_SECONDS = 10;
    private static final int PROGRESS_UPDATE_INTERVAL = 10000;
    private static final int MAX_CONNECTION_RETRIES = 2;
    private static final long RETRY_DELAY_MS = 500;

   
    private static final int RECENT_ITEMS_LIMIT = 20;
    private static final int MAX_EMBEDDED_ITEMS = 50;
    private static final long MAX_DOCUMENT_SIZE_BYTES = 1_000_000;
    private static final long DOCUMENT_SIZE_WARNING_THRESHOLD = 800_000;

    
    private MariadbConnectionRequestDTO mysqlConfig;
    private String currentDatabase;
    private final Map<String, Map<String, Object>> relationshipCache = new ConcurrentHashMap<>();
    private final Map<String, Long> documentSizeTracker = new ConcurrentHashMap<>();


    private final Map<String, JsonObject> persistentlyFailedDocs = new ConcurrentHashMap<>();

   
   
    private final AtomicLong globalDocumentsMigrated = new AtomicLong(0);
    
    private final AtomicLong sameAsSourceBatchCounter = new AtomicLong(0);
    
    
//    private volatile long sameAsSourceTotalDocs = 0;
    private volatile long sameAsSourceTotalDocs = 0;
    private volatile long sameAsSourceTotalMysqlRows = 0;


   
    private String currentJobId;
    private long migrationStartTime;
    private long totalRowsToMigrate = 0;
    private long totalDocumentsPredicted = 0;
    private final AtomicLong totalRowsMigrated = new AtomicLong(0);
    private final AtomicLong totalDocumentsCreated = new AtomicLong(0);
    private final AtomicInteger completedTables = new AtomicInteger(0);
    private volatile int currentSpeed = 0;
    private volatile long lastUpdateTime = 0;
    private volatile long lastMigratedCount = 0;

    
    private volatile int totalTablesToMigrate = 0;

   
    private volatile long cumulativeRowsMigrated = 0;
    private volatile long cumulativeTotalRows = 0;
    private volatile int currentDatabaseIndex = 0;
    private volatile int totalDatabasesToMigrate = 0;
    private volatile String currentMigratingDatabase = "";
    private volatile boolean isCumulativeMigration = false;
    private final Map<String, Long> databaseRowCounts = new ConcurrentHashMap<>();
    private volatile long currentMigrationTotalRows = 0;
    private volatile long currentMigrationPredictedDocs = 0;
   
    private volatile boolean showCumulativeProgressOnly = false;
    private volatile String overrideJobId = null;
   

    
    private volatile long lastCumulativeUpdateTime = 0;
    private volatile long lastCumulativeMigrated = 0;

    @Autowired
    private MariadbConnectionService mySQLConnectionService;

    @Autowired
    private CouchbaseConnectionService couchbaseConnectionService;

    @Autowired
    private Compositeprimary compositePrimaryService;

    @Autowired
    private ManyToManyRelationshipService manyToManyRelationshipService;

    @Autowired
    private StrictRelationshipDetector relationshipDetector;

    @Autowired
    private WebSocketProgressService progressService;
    
    @Autowired
    private MigrationCheckpointService checkpointService;

    @Autowired
    private NetworkMonitor networkMonitor;

    private volatile boolean shouldStop = false;

   
    @Autowired
    private CDCService cdcService;
    @Autowired
    private MigrationStateTracker migrationStateTracker;
    @Autowired
    private EnterpriseEncryptionService encryptionService;

    private static final String RELATIONSHIP_TYPE_ONE_TO_ONE = "ONE_TO_ONE";
    private static final String RELATIONSHIP_TYPE_ONE_TO_MANY = "ONE_TO_MANY";
    private static final String RELATIONSHIP_TYPE_MANY_TO_MANY = "MANY_TO_MANY";

   

    public static class HybridDocumentMetadata {
        private boolean hasHistory;
        private String historyKey;
        private int recentItemsCount;
        private int historicalItemsCount;
        private int totalItemsCount;
        private long lastUpdated;
        private String historyType;

        public HybridDocumentMetadata() {
            this.lastUpdated = System.currentTimeMillis();
        }

        public JsonObject toJson() {
            JsonObject json = JsonObject.create();
            json.put("has_history", hasHistory);
            json.put("history_key", historyKey);
            json.put("recent_items_count", recentItemsCount);
            json.put("historical_items_count", historicalItemsCount);
            json.put("total_items_count", totalItemsCount);
            json.put("last_updated", Instant.ofEpochMilli(lastUpdated).toString());
            json.put("history_type", historyType);
            return json;
        }

        public boolean isHasHistory() { return hasHistory; }
        public void setHasHistory(boolean hasHistory) { this.hasHistory = hasHistory; }
        public String getHistoryKey() { return historyKey; }
        public void setHistoryKey(String historyKey) { this.historyKey = historyKey; }
        public int getRecentItemsCount() { return recentItemsCount; }
        public void setRecentItemsCount(int recentItemsCount) { this.recentItemsCount = recentItemsCount; }
        public int getHistoricalItemsCount() { return historicalItemsCount; }
        public void setHistoricalItemsCount(int historicalItemsCount) { this.historicalItemsCount = historicalItemsCount; }
        public int getTotalItemsCount() { return totalItemsCount; }
        public void setTotalItemsCount(int totalItemsCount) { this.totalItemsCount = totalItemsCount; }
    }

    public static class HybridMigrationStats {
        private AtomicInteger totalParents = new AtomicInteger(0);
        private AtomicInteger parentsWithEmbeddedOnly = new AtomicInteger(0);
        private AtomicInteger parentsWithHybrid = new AtomicInteger(0);
        private AtomicInteger historyDocumentsCreated = new AtomicInteger(0);
        private AtomicLong totalChildItems = new AtomicLong(0);
        private AtomicLong embeddedItems = new AtomicLong(0);
        private AtomicLong historicalItems = new AtomicLong(0);

        public JsonObject toJson() {
            JsonObject json = JsonObject.create();
            json.put("total_parents", totalParents.get());
            json.put("parents_with_embedded_only", parentsWithEmbeddedOnly.get());
            json.put("parents_with_hybrid", parentsWithHybrid.get());
            json.put("history_documents_created", historyDocumentsCreated.get());
            json.put("total_child_items", totalChildItems.get());
            json.put("embedded_items", embeddedItems.get());
            json.put("historical_items", historicalItems.get());
            return json;
        }

        public void setTotalParents(int count) { totalParents.set(count); }
        public void incrementParentsWithEmbeddedOnly() { parentsWithEmbeddedOnly.incrementAndGet(); }
        public void incrementParentsWithHybrid() { parentsWithHybrid.incrementAndGet(); }
        public void incrementHistoryDocumentsCreated() { historyDocumentsCreated.incrementAndGet(); }
        public void incrementTotalChildItems(long count) { totalChildItems.addAndGet(count); }
        public void incrementEmbeddedItems(long count) { embeddedItems.addAndGet(count); }
        public void incrementHistoricalItems(long count) { historicalItems.addAndGet(count); }
    }
   
   
    public void setShowCumulativeProgressOnly(boolean enabled) {
        this.showCumulativeProgressOnly = enabled;
        logger.info(" Cumulative progress mode: {}", enabled ? "ENABLED" : "DISABLED");
    }
   
    public void setCurrentJobId(String jobId) {
        this.overrideJobId = jobId;
        logger.info(" Job ID override set: {}", jobId);
    }

    
    public void clearCurrentJobId() {
        this.overrideJobId = null;
        logger.info(" Job ID override cleared");
    }
    
    
//    public void initSameAsSourceProgress(long totalPredictedDocs) {
//        this.sameAsSourceBatchCounter.set(0);
//        this.sameAsSourceTotalDocs = totalPredictedDocs;
//        logger.info(" sameAsSource global counter initialized: total={}", totalPredictedDocs);
//    }
    
    public void initSameAsSourceProgress(long totalPredictedDocs, long totalMysqlRows) {
        this.sameAsSourceBatchCounter.set(0);
        this.sameAsSourceTotalDocs = totalPredictedDocs;
        this.sameAsSourceTotalMysqlRows = totalMysqlRows;
        logger.info(" sameAsSource global counter initialized: totalDocs={}, totalRows={}", 
            totalPredictedDocs, totalMysqlRows);
    }
    
    
    public void reconcileSameAsSourceProgress(long actualDocumentsCreated) {
        if (sameAsSourceTotalDocs > 0) {
            sameAsSourceBatchCounter.set(actualDocumentsCreated);
            sameAsSourceTotalDocs = actualDocumentsCreated;
            logger.info(" sameAsSource counter reconciled → {}/{} (100%)",
                actualDocumentsCreated, actualDocumentsCreated);
        }
    }
    
    
    public void resetSameAsSourceProgress() {
        this.sameAsSourceBatchCounter.set(0);
        this.sameAsSourceTotalDocs = 0;
        this.sameAsSourceTotalMysqlRows = 0;
        logger.info(" sameAsSource global counter reset");
    }
   


   
    private void initializeConnectionConfig(MariadbConnectionRequestDTO config, String database) {
        this.mysqlConfig = config;
        this.currentDatabase = database;
        logger.info(" Connection config initialized (NO POOL - each thread creates its own connection)");
    }

    
    private Connection createConnection() throws SQLException {
        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, currentDatabase);
        conn.setAutoCommit(false);
        return conn;
    }

    
    private void startWebSocketProgressThread(String jobId, long totalRows, long predictedDocuments, int totalTables) {
        this.currentJobId = jobId;
        this.migrationStartTime = System.currentTimeMillis();
        this.totalRowsToMigrate = totalRows;
        this.totalDocumentsPredicted = predictedDocuments;
        this.totalRowsMigrated.set(0);
        this.totalDocumentsCreated.set(0);
        this.completedTables.set(0);
        this.lastUpdateTime = migrationStartTime;
        this.lastMigratedCount = 0;

        new Thread(() -> {
            while (totalRowsMigrated.get() < totalRowsToMigrate || totalDocumentsCreated.get() < totalDocumentsPredicted) {
                try {
                    Thread.sleep(2000);

                    long now = System.currentTimeMillis();
                    long timeDiff = now - lastUpdateTime;

                    if (timeDiff > 0) {
                        long rowsDiff = totalRowsMigrated.get() - lastMigratedCount;
                        currentSpeed = (int)((rowsDiff * 1000) / timeDiff);
                        lastUpdateTime = now;
                        lastMigratedCount = totalRowsMigrated.get();
                    }

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }

            logger.info(" WebSocket progress thread completed for job: {}", jobId);
        }).start();

        logger.info(" Started WebSocket progress thread for job: {} ({} rows → {} predicted docs, {} tables)",
                jobId, totalRows, predictedDocuments, totalTables);
    }

   
    private void sendWebSocketTableStart(String jobId, String tableName, long tableTotalRows,
                                         int tableIndex, int totalTables, String tableType) {
        progressService.sendStatus(jobId, "TABLE_START",
                String.format("Starting migration of table: %s (%d/%d) - %d rows (%s)",
                        tableName, tableIndex, totalTables, tableTotalRows, tableType));
    }

    
    private void sendWebSocketTableComplete(String jobId, String tableName, long migratedRows,
                                            long migratedDocuments, long totalRows,
                                            long durationSeconds, int averageSpeed) {
        progressService.sendStatus(jobId, "TABLE_COMPLETE",
                String.format("Table %s completed: %d/%d rows → %d documents in %d seconds (avg speed: %d rows/sec)",
                        tableName, migratedRows, totalRows, migratedDocuments, durationSeconds, averageSpeed));
    }


    
    
    
    
    public Map<String, Object> migrate(
            String database,
            List<String> tables,
            String bucket,
            String scope,
            String collection,
            boolean skipInitialTotal) throws Exception {

        globalDocumentsMigrated.set(0);

        long startTime = System.currentTimeMillis();

        String jobId;
        if (overrideJobId != null && !overrideJobId.isEmpty()) {
            jobId = overrideJobId;
            logger.info(" Using OVERRIDE job ID: {} (SameAsSource mode)", jobId);
        } else {
            jobId = "MIG_" + System.currentTimeMillis() + "_"
                    + UUID.randomUUID().toString().substring(0, 8);
            logger.info(" Starting migration job {}: {} tables", jobId, tables.size());
        }

        this.currentJobId = jobId;

        MariadbConnectionRequestDTO mysqlConfig = mySQLConnectionService.getStoredConnectionConfig();
        if (mysqlConfig == null) {
            throw new RuntimeException(
                    "MySQL connection not established. Please test MySQL connection first " +
                    "using /api/mysql/test-connection");
        }

        logger.info(" Using stored MariaDB connection: {}:{}", mysqlConfig.getHost(), mysqlConfig.getPort());

        initializeConnectionConfig(mysqlConfig, database);

        Connection testConn = createConnection();
        logger.info("Connected to MariaDB database: {}", database);

        // ------------------------------------------------------------------
        // Step 0: Count ALL tables before migration starts  ← UNCHANGED
        // ------------------------------------------------------------------
        logger.info(" Step 0: Counting ALL tables before migration starts...");
        Map<String, Long> allTableCounts = new HashMap<>();
        long totalAllRows = 0;

        for (String table : tables) {
            long rowCount = getTotalRowCount(testConn, table);
            allTableCounts.put(table, rowCount);
            totalAllRows += rowCount;
            logger.info("  {}: {} rows", table, rowCount);
        }

        logger.info(" Total rows across {} tables: {}", tables.size(), totalAllRows);

        this.totalTablesToMigrate = tables.size();

        if (!skipInitialTotal) {
            progressService.sendInitialTotal(jobId, totalAllRows, tables.size());
            logger.info(" Sent initial total: {} rows, {} tables", totalAllRows, tables.size());
        } else {
            logger.info(" Skipping sendInitialTotal (part of bulk migration)");
        }

        progressService.sendStatus(jobId, "STARTING",
                String.format("Starting migration: %s → %s (%,d rows across %,d tables)",
                        database, bucket, totalAllRows, tables.size()));

        this.currentMigrationTotalRows    = totalAllRows;
        this.currentMigrationPredictedDocs = 0;
        this.migrationStartTime           = System.currentTimeMillis();

        logger.info(" DEBUG: Set migration tracking - Rows: {}, Tables: {}, StartTime: {}",
                this.currentMigrationTotalRows, this.totalTablesToMigrate, this.migrationStartTime);

        // ------------------------------------------------------------------
        // Step 1: Identify composite primary-key tables  ← UNCHANGED
        // ------------------------------------------------------------------
        logger.info(" Step 1: Identifying composite primary key tables");
        List<String> compositeTables         = new ArrayList<>();
        List<String> compositeTablesMigrated = new ArrayList<>();

        for (String table : tables) {
            List<String> primaryKeys = getPrimaryKeyColumns(testConn, database, table);
            if (primaryKeys != null && primaryKeys.size() > 1) {
                compositeTables.add(table);
                logger.info("  Found composite PK table: {} with PKs: {}", table, primaryKeys);
            }
        }

        // ------------------------------------------------------------------
        // FIX 1 — Step 2: Detect relationships on ALL tables
        //          Original removed compositeTables before detection which
        //          caused junction tables to be completely missed.
        // ------------------------------------------------------------------
        logger.info(" Step 2: Detecting relationships for {} tables", tables.size());

        Map<String, Relationship> allRelationships =
                relationshipDetector.detectAllRelationships(testConn, database, tables); // ← ALL tables

        if (!allRelationships.isEmpty()) {
            logger.info(" Detected {} relationships via foreign keys", allRelationships.size());
        } else {
            logger.warn(" No foreign keys found - tables will be migrated independently");
        }

        logger.info(" Total relationships: {}", allRelationships.size());

        // ------------------------------------------------------------------
        // FIX 2 — Identify which composite tables are M2M junction tables.
        //          A junction table is a composite table that has FK refs
        //          from at least 2 distinct parent tables.
        // ------------------------------------------------------------------
        List<String> manyToManyJunctionTables = new ArrayList<>();

        for (String compositeTable : compositeTables) {
            long fkParentCount = allRelationships.values().stream()
                    .filter(rel -> compositeTable.equalsIgnoreCase(rel.getChildTable()))
                    .map(Relationship::getParentTable)
                    .distinct()
                    .count();

            if (fkParentCount >= 2) {
                manyToManyJunctionTables.add(compositeTable);
                logger.info("  Identified M2M junction table: {}", compositeTable);
            }
        }

        logger.info(" M2M junction tables found: {}", manyToManyJunctionTables);

        // Remove composite tables from the list for relationship detection
        // (kept identical position to original)
        List<String> tablesForRelationshipDetection = new ArrayList<>(tables);
        tablesForRelationshipDetection.removeAll(compositeTables);

        progressService.sendStatus(jobId, "CLASSIFYING_TABLES",
                "Classifying tables into parents, children, and independent");

        // ------------------------------------------------------------------
        // FIX A — Step 3: Exclude junction tables from classification so
        //          they are NOT treated as regular child tables.
        //          Original passed tablesForRelationshipDetection which still
        //          contained junction tables, making them regular children.
        // ------------------------------------------------------------------
        logger.info(" Step 3: Classifying tables");

        List<String> tablesForClassification = new ArrayList<>(tablesForRelationshipDetection);
        tablesForClassification.removeAll(manyToManyJunctionTables); // ← FIX A

        Map<String, List<String>> classification =
                classifyTables(tablesForClassification, allRelationships);

        List<String> independentTables = classification.get("independent");
        List<String> parentTables      = classification.get("parents");
        List<String> childTables       = classification.get("children");

        // ------------------------------------------------------------------
        // FIX B — Demote parent tables whose ONLY children are junction
        //          tables. After FIX A, those parents have no remaining
        //          children so Step 8 would embed nothing useful.
        //          Move them to independentTables so Step 7 migrates them
        //          flat, and Step 8b (M2M) enriches them correctly.
        // ------------------------------------------------------------------
        List<String> demotedParents = new ArrayList<>();

        for (String parentTable : parentTables) {
            boolean hasNonJunctionChild = allRelationships.values().stream()
                    .filter(rel -> parentTable.equalsIgnoreCase(rel.getParentTable()))
                    .map(Relationship::getChildTable)
                    .anyMatch(child -> !manyToManyJunctionTables
                            .stream()
                            .anyMatch(j -> j.equalsIgnoreCase(child)));

            if (!hasNonJunctionChild) {
                demotedParents.add(parentTable);
                logger.info("  Demoting {} → INDEPENDENT (only child was a junction table)",
                        parentTable);
            }
        }

        parentTables.removeAll(demotedParents);
        independentTables.addAll(demotedParents);

        logger.info("  Independent tables: {}", independentTables);
        logger.info(" ‍ Parent tables: {}",      parentTables);
        logger.info("  Child tables (will be embedded): {}", childTables);
        logger.info("  Composite tables: {}",    compositeTables);
        logger.info("  M2M junction tables: {}", manyToManyJunctionTables);

        progressService.sendStatus(jobId, "PREDICTING_COUNTS",
                "Predicting document counts and relationships");

        // ------------------------------------------------------------------
        // Step 4: Predict document counts  ← UNCHANGED
        // ------------------------------------------------------------------
        logger.info(" Step 4: Predicting document counts BEFORE any migration");

        Map<String, Object> documentPrediction = predictDocumentCounts(
                testConn,
                independentTables,
                parentTables,
                childTables,
                allRelationships);

        long totalMySQLRows    = ((Number) documentPrediction.get("total_mysql_rows")).longValue();
        long totalPredictedDocs = ((Number) documentPrediction.get("total_couchbase_documents")).longValue();

        long compositeTableRows = 0;
        for (String compositeTable : compositeTables) {
            compositeTableRows += allTableCounts.get(compositeTable);
        }
        totalPredictedDocs += compositeTableRows;

        logger.info(" Document prediction COMPLETE:");
        logger.info("   - Non-composite tables: {} rows → {} documents",
                totalMySQLRows, totalPredictedDocs - compositeTableRows);
        logger.info("   - Composite tables: {} rows → {} documents",
                compositeTableRows, compositeTableRows);
        logger.info("   - TOTAL: {} MariaDB"
        		+ " rows → {} Couchbase documents",
                totalAllRows, totalPredictedDocs);

        this.currentMigrationTotalRows     = totalAllRows;
        this.currentMigrationPredictedDocs = totalPredictedDocs;

        if (skipInitialTotal) {
            startWebSocketProgressThread(jobId, totalAllRows, totalPredictedDocs,
                    tables.size() + compositeTablesMigrated.size());
            logger.info("✅ Started WebSocket progress thread for sameAsSource mode");
        }

        // ------------------------------------------------------------------
        // CDC before migration  ← UNCHANGED
        // ------------------------------------------------------------------
        int cdcPreMigrationSuccess         = 0;
        List<String> cdcPreMigrationFailed = new ArrayList<>();

        try {
            logger.info(" ========== STARTING CDC BEFORE MIGRATION (DURING MODE) ==========");
            for (String table : tables) {
                try {
                    long tableRowCount = allTableCounts.get(table);
                    migrationStateTracker.startMigration(database, table, tableRowCount);
                    cdcService.startCDC(database, table, bucket, scope, collection);
                    cdcPreMigrationSuccess++;
                    cdcService.setJobIdForTable(database, table, jobId);
                    logger.info(" CDC started BEFORE migration: {}.{} → {}.{}.{}",
                            database, table, bucket, scope, collection);
                } catch (Exception e) {
                    cdcPreMigrationFailed.add(table);
                    logger.warn(" Failed to start CDC for {}.{}: {}",
                            database, table, e.getMessage());
                }
            }
            logger.info(" CDC Pre-Migration Summary: {}/{} tables have CDC enabled",
                    cdcPreMigrationSuccess, tables.size());
            if (!cdcPreMigrationFailed.isEmpty()) {
                logger.warn(" CDC failed for tables: {}", cdcPreMigrationFailed);
            }
        } catch (Exception e) {
            logger.error(" Error starting CDC before migration: {}", e.getMessage());
        }

        Collection targetCollection = couchbaseConnectionService.getCluster()
                .bucket(bucket)
                .scope(scope)
                .collection(collection);
        logger.info("Connected to Couchbase");

        Map<String, Object> result       = new HashMap<>();
        HybridMigrationStats hybridStats = new HybridMigrationStats();

        long manualModeRowsMigrated    = 0;
        long manualModeDocsMigrated    = 0;
        int  manualModeCompletedTables = 0;

        try {

            // --------------------------------------------------------------
            // Step 6: Migrate composite PK tables  ← UNCHANGED
            // --------------------------------------------------------------
            if (!compositeTables.isEmpty()) {
                progressService.sendStatus(jobId, "MIGRATING_COMPOSITE_TABLES",
                        String.format("Migrating %d composite tables", compositeTables.size()));
                logger.info(" Step 6: Migrating {} composite PK tables", compositeTables.size());

                for (int i = 0; i < compositeTables.size(); i++) {
                    String compositeTable = compositeTables.get(i);
                    long   tableStartTime = System.currentTimeMillis();

                    try {
                        logger.info("=== MIGRATING COMPOSITE TABLE: {} ===", compositeTable);

                        if (!skipInitialTotal) {
                            sendWebSocketTableStart(jobId, compositeTable,
                                    allTableCounts.get(compositeTable),
                                    i + 1, compositeTables.size(), "COMPOSITE");
                        }

                        List<String> primaryKeys =
                                getPrimaryKeyColumns(testConn, database, compositeTable);

                        Map<String, Object> compositeResult =
                                compositePrimaryService.migrateCompositeKeyAsGrouped(
                                        testConn, targetCollection, compositeTable, primaryKeys);

                        boolean success =
                                (Boolean) compositeResult.getOrDefault("success", false);

                        if (success) {
                            compositeTablesMigrated.add(compositeTable);
                            logger.info(" Composite migration successful: {}", compositeTable);

                            long tableRows = allTableCounts.get(compositeTable);
                            totalDocumentsCreated.addAndGet(tableRows);
                            globalDocumentsMigrated.addAndGet(tableRows);
                            totalRowsMigrated.addAndGet(tableRows);

                            manualModeRowsMigrated += tableRows;
                            manualModeDocsMigrated += tableRows;
                            manualModeCompletedTables++;
                            completedTables.incrementAndGet();

                            if (!skipInitialTotal) {
                                long tableDuration =
                                        (System.currentTimeMillis() - tableStartTime) / 1000;
                                int speed =
                                        tableDuration > 0 ? (int) (tableRows / tableDuration) : 0;

                                sendWebSocketTableComplete(jobId, compositeTable,
                                        tableRows, tableRows, tableRows, tableDuration, speed);

                                progressService.sendOverallProgress(
                                        jobId, manualModeRowsMigrated, totalAllRows,
                                        manualModeDocsMigrated, totalPredictedDocs,
                                        speed, manualModeCompletedTables, totalTablesToMigrate);
                            }
                        } else {
                            logger.warn(" Composite migration failed for {}: {}",
                                    compositeTable, compositeResult.get("error"));
                        }

                    } catch (Exception e) {
                        logger.error(" Error migrating composite table {}: {}",
                                compositeTable, e.getMessage());
                        progressService.sendError(jobId,
                                "Failed to migrate composite table: "
                                + compositeTable + " - " + e.getMessage());
                    }
                }

                tables.removeAll(compositeTables);
                logger.info(" After composite migration, {} tables remain for main migration",
                        tables.size());
            }

            // --------------------------------------------------------------
            // Step 7: Migrate independent tables  ← UNCHANGED
            //         (students and courses now arrive here via FIX B demotion
            //          and get migrated as flat documents — M2M will enrich them
            //          in Step 8b below)
            // --------------------------------------------------------------
            logger.info(" Step 7: Migrating {} independent tables WITH ENCRYPTION",
                    independentTables.size());

            for (int i = 0; i < independentTables.size(); i++) {
                String table          = independentTables.get(i);
                long   tableStartTime = System.currentTimeMillis();

                if (!skipInitialTotal) {
                    sendWebSocketTableStart(jobId, table,
                            allTableCounts.get(table),
                            i + 1, independentTables.size(), "INDEPENDENT");
                }

                logger.info("=== MIGRATING INDEPENDENT TABLE: {} ===", table);

                long tableRows = allTableCounts.get(table);

                long documentsCreated = migrateTableStandalone(
                        database, table, targetCollection, jobId,
                        tableRows, totalAllRows, totalPredictedDocs);

                totalDocumentsCreated.addAndGet(documentsCreated);

                manualModeRowsMigrated += tableRows;
                manualModeDocsMigrated += documentsCreated;
                manualModeCompletedTables++;
                completedTables.incrementAndGet();

                long tableDuration = (System.currentTimeMillis() - tableStartTime) / 1000;
                int  tableAvgSpeed = tableDuration > 0 ? (int) (tableRows / tableDuration) : 0;

                if (!skipInitialTotal) {
                    sendWebSocketTableComplete(jobId, table, tableRows, documentsCreated,
                            tableRows, tableDuration, tableAvgSpeed);

                    progressService.sendOverallProgress(
                            jobId, manualModeRowsMigrated, totalAllRows,
                            manualModeDocsMigrated, totalPredictedDocs,
                            tableAvgSpeed, manualModeCompletedTables, totalTablesToMigrate);
                }
            }

            progressService.sendStatus(jobId, "MIGRATING_PARENT_TABLES",
                    String.format("Migrating %d parent tables with embedded children",
                            parentTables.size()));

            // --------------------------------------------------------------
            // Step 8: Migrate parent tables with embedded children  ← UNCHANGED
            //         except for FIX C guard that skips any parent whose
            //         children are ALL junction tables (prevents raw junction
            //         data being embedded under field name "student_course")
            // --------------------------------------------------------------
            logger.info(
                    " Step 8: Migrate parent tables WITH embedded children (RECURSIVE) AND ENCRYPTION");

            for (int i = 0; i < parentTables.size(); i++) {
                String parentTable    = parentTables.get(i);
                long   parentStartTime = System.currentTimeMillis();

                // ----------------------------------------------------------
                // FIX C — Skip parents whose ONLY children are junction tables.
                //          They are handled entirely by Step 8b (M2M).
                //          Without this guard Step 8 embeds raw junction rows
                //          under field name "student_course" which is wrong.
                // ----------------------------------------------------------
                boolean allChildrenAreJunctions = allRelationships.values().stream()
                        .filter(rel -> parentTable.equalsIgnoreCase(rel.getParentTable()))
                        .map(Relationship::getChildTable)
                        .allMatch(child -> manyToManyJunctionTables.stream()
                                .anyMatch(j -> j.equalsIgnoreCase(child)));

                if (allChildrenAreJunctions && !manyToManyJunctionTables.isEmpty()) {
                    logger.info(
                            " Step 8: Skipping {} — all children are M2M junction tables," +
                            " will be handled by Step 8b", parentTable);
                    continue; // ← skip; Step 8b handles this table
                }
                // ----------------------------------------------------------
                // End FIX C — everything below is UNCHANGED original code
                // ----------------------------------------------------------

                if (!skipInitialTotal) {
                    sendWebSocketTableStart(jobId, parentTable,
                            allTableCounts.get(parentTable),
                            i + 1, parentTables.size(), "PARENT");
                }

                long parentRows = allTableCounts.get(parentTable);

                long documentsCreated = migrateParentWithEmbeddedChildren(
                        database, parentTable, allRelationships,
                        targetCollection, hybridStats, jobId, parentRows);

                totalDocumentsCreated.addAndGet(documentsCreated);

                manualModeRowsMigrated += parentRows;
                manualModeDocsMigrated += documentsCreated;
                manualModeCompletedTables++;
                completedTables.incrementAndGet();

                long parentDuration = (System.currentTimeMillis() - parentStartTime) / 1000;
                int  parentAvgSpeed = parentDuration > 0 ? (int) (parentRows / parentDuration) : 0;

                if (!skipInitialTotal) {
                    sendWebSocketTableComplete(jobId, parentTable, parentRows, documentsCreated,
                            parentRows, parentDuration, parentAvgSpeed);

                    progressService.sendOverallProgress(
                            jobId, manualModeRowsMigrated, totalAllRows,
                            manualModeDocsMigrated, totalPredictedDocs,
                            parentAvgSpeed, manualModeCompletedTables, totalTablesToMigrate);
                }
            }

            // ==============================================================
            // FIX 3 — Step 8b: Process Many-to-Many relationships.
            //          Placed AFTER Step 8 so M2M embedding always runs LAST
            //          and cannot be overwritten by parent-child embedding.
            //          Wraps everything in try/catch so a M2M failure never
            //          aborts the rest of the migration.
            // ==============================================================
            if (!manyToManyJunctionTables.isEmpty()) {
                logger.info(" Step 8b: Processing {} M2M junction table(s): {}",
                        manyToManyJunctionTables.size(), manyToManyJunctionTables);

                try (Connection m2mConn = createConnection()) {

                    Map<String, Map<String, JsonObject>> allTableDocuments = new HashMap<>();
                    Map<String, Map<String, JsonObject>> originalTableData = new HashMap<>();

                    // Load independent tables (students, courses etc.) from MySQL
                    for (String table : independentTables) {
                        Map<String, JsonObject> docs = loadDocumentsFromMySQL(m2mConn, table);
                        allTableDocuments.put(table, docs);
                        originalTableData.put(table, new HashMap<>(docs));
                        logger.info(" Loaded {} docs from independent table: {} for M2M",
                                docs.size(), table);
                    }

                    // Load any parent tables that were SKIPPED in Step 8
                    // (those whose only children were junction tables)
                    for (String parentTable : parentTables) {
                        boolean allChildrenAreJunctions = allRelationships.values().stream()
                                .filter(rel -> parentTable.equalsIgnoreCase(rel.getParentTable()))
                                .map(Relationship::getChildTable)
                                .allMatch(child -> manyToManyJunctionTables.stream()
                                        .anyMatch(j -> j.equalsIgnoreCase(child)));

                        if (allChildrenAreJunctions
                                && !allTableDocuments.containsKey(parentTable)) {
                            Map<String, JsonObject> docs =
                                    loadDocumentsFromMySQL(m2mConn, parentTable);
                            allTableDocuments.put(parentTable, docs);
                            originalTableData.put(parentTable, new HashMap<>(docs));
                            logger.info(
                                    " Loaded {} docs from skipped parent: {} for M2M processing",
                                    docs.size(), parentTable);
                        }
                    }

                    // Load junction table documents
                    for (String junctionTable : manyToManyJunctionTables) {
                        Map<String, JsonObject> junctionDocs =
                                loadDocumentsFromMySQL(m2mConn, junctionTable);
                        allTableDocuments.put(junctionTable, junctionDocs);
                        logger.info(" Loaded {} junction docs from: {}",
                                junctionDocs.size(), junctionTable);
                    }

                    // Process each unique parent↔child pair once
                    Set<String> processedPairs = new HashSet<>();

                    for (String junctionTable : manyToManyJunctionTables) {

                        List<String> linkedParents = allRelationships.values().stream()
                                .filter(rel -> junctionTable.equalsIgnoreCase(
                                        rel.getChildTable()))
                                .map(Relationship::getParentTable)
                                .distinct()
                                .collect(Collectors.toList());

                        if (linkedParents.size() < 2) {
                            logger.warn(
                                    " Junction table {} has fewer than 2 parent references, skipping",
                                    junctionTable);
                            continue;
                        }

                        String tableA  = linkedParents.get(0);
                        String tableB  = linkedParents.get(1);
                        String pairKey = tableA + "||" + tableB;

                        if (processedPairs.contains(pairKey)) {
                            logger.info(" M2M pair already processed: {} <-> {}, skipping",
                                    tableA, tableB);
                            continue;
                        }
                        processedPairs.add(pairKey);

                        Relationship m2mRel = buildManyToManyRelationship(
                                junctionTable, tableA, tableB, allRelationships);

                        if (m2mRel == null) {
                            logger.warn(
                                    " Could not build M2M Relationship for junction: {}, skipping",
                                    junctionTable);
                            continue;
                        }

                        logger.info(" Processing M2M: {} <-> {} via junction {}",
                                m2mRel.getParentTable(),
                                m2mRel.getChildTable(),
                                m2mRel.getJunctionTable());

                        boolean m2mSuccess =
                                manyToManyRelationshipService
                                        .processManyToManyRelationshipOptimized(
                                                m2mConn,
                                                targetCollection,
                                                allTableDocuments,
                                                originalTableData,
                                                m2mRel);

                        logger.info(" M2M result for {} <-> {} via {}: {}",
                                m2mRel.getParentTable(),
                                m2mRel.getChildTable(),
                                m2mRel.getJunctionTable(),
                                m2mSuccess ? "SUCCESS ✅" : "FAILED ❌");
                    }

                } catch (Exception e) {
                    // M2M failure must NOT abort the overall migration
                    logger.error(
                            " Step 8b M2M processing failed (migration continues): {}",
                            e.getMessage(), e);
                }

            } else {
                logger.info(" Step 8b: No M2M junction tables detected, skipping");
            }
            // ==============================================================
            // End of FIX 3 (Step 8b)
            // ==============================================================

            progressService.sendStatus(jobId, "CLEANING_UP",
                    "Cleaning up and finalizing migration");

            // --------------------------------------------------------------
            // Step 9: Child tables already embedded — skip  ← UNCHANGED
            // --------------------------------------------------------------
            logger.info(" Step 9: Child tables already embedded - skipping");
            logger.info(" Skipped tables: {}", childTables);

            long historyDocs = hybridStats.historyDocumentsCreated.get();
            if (historyDocs > 0) {
                totalDocumentsCreated.addAndGet(historyDocs);
                manualModeDocsMigrated += historyDocs;
                logger.info("Added {} history documents to total", historyDocs);
            }

            // --------------------------------------------------------------
            // Step 10: Decryption verification  ← UNCHANGED
            // --------------------------------------------------------------
            logger.info(" Step 10: DECRYPTION VERIFICATION (TESTING ENCRYPTED FIELDS)");
            Map<String, Object> decryptionResults = new HashMap<>();
            int totalDecryptionTests = 0;
            int decryptionSuccess    = 0;
            int decryptionFailed     = 0;

            List<String> allMigratedTablesForTest = new ArrayList<>();
            allMigratedTablesForTest.addAll(independentTables);
            allMigratedTablesForTest.addAll(parentTables);
            allMigratedTablesForTest.addAll(compositeTablesMigrated);

            for (String table : allMigratedTablesForTest) {
                try {
                    logger.info("  Testing decryption for table: {}", table);
                    int testsForThisTable =
                            testTableDecryption(database, table, targetCollection, 3);
                    decryptionResults.put(table + "_decryption_tests", testsForThisTable);
                    if (testsForThisTable > 0) {
                        decryptionSuccess++;
                        logger.info("  Table {}: Decryption works", table);
                    } else {
                        decryptionFailed++;
                        logger.error("  Table {}: Decryption failed", table);
                    }
                    totalDecryptionTests += testsForThisTable;
                } catch (Exception e) {
                    logger.error("  Decryption test error for {}: {}", table, e.getMessage());
                    decryptionFailed++;
                }
            }

            logger.info("DECRYPTION VERIFICATION SUMMARY:");
            logger.info(" Tables tested: {}",        allMigratedTablesForTest.size());
            logger.info(" Successful tables: {}",     decryptionSuccess);
            logger.info(" Failed tables: {}",          decryptionFailed);
            logger.info(" Total document tests: {}",   totalDecryptionTests);

            if (decryptionFailed > 0) {
                logger.error(" WARNING: {} tables have DECRYPTION ISSUES!", decryptionFailed);
                progressService.sendStatus(jobId, "DECRYPTION_WARNING",
                        String.format("%d tables have decryption issues", decryptionFailed));
            } else {
                logger.info(" ALL tables decrypt successfully!");
                progressService.sendStatus(jobId, "DECRYPTION_SUCCESS",
                        "All encrypted fields can be decrypted");
            }

            // Migration tracking completion  ← UNCHANGED
            try {
                logger.info(" ========== COMPLETING MIGRATION TRACKING ==========");
                List<String> allMigratedTables = new ArrayList<>();
                allMigratedTables.addAll(independentTables);
                allMigratedTables.addAll(parentTables);
                allMigratedTables.addAll(childTables);
                allMigratedTables.addAll(compositeTablesMigrated);

                for (String table : allMigratedTables) {
                    try {
                        migrationStateTracker.completeMigration(database, table);
                        logger.info(" Migration tracking completed for {}.{}", database, table);
                    } catch (Exception e) {
                        logger.warn(
                                " Failed to complete migration tracking for {}.{}: {}",
                                database, table, e.getMessage());
                    }
                }
                logger.info(" Migration tracking completed for {} tables",
                        allMigratedTables.size());
            } catch (Exception e) {
                logger.error(" Error completing migration tracking: {}", e.getMessage());
            }

            if (!skipInitialTotal) {
                progressService.sendOverallProgress(
                        jobId, manualModeRowsMigrated, totalAllRows,
                        manualModeDocsMigrated, totalPredictedDocs,
                        0, manualModeCompletedTables, totalTablesToMigrate);
                logger.info("📊 Sent final OVERALL_PROGRESS (100%) for manual mode");
            }

            // Build result map  ← UNCHANGED (two extra M2M keys added at end)
            long   endTime      = System.currentTimeMillis();
            double duration     = (endTime - startTime) / 1000.0;
            int    averageSpeed = duration > 0 ? (int) (totalRowsMigrated.get() / duration) : 0;

            result.put("success",                     true);
            result.put("jobId",                       jobId);
            result.put("message",                     "Migration completed successfully");
            result.put("duration_seconds",            duration);
            result.put("mysql_rows_processed",        totalRowsMigrated.get());
            result.put("couchbase_documents_created", totalDocumentsCreated.get());
            result.put("predicted_documents",         totalPredictedDocs);
            result.put("mode",
                    "FAST_3LEVEL_NESTING_WITH_COMPOSITE_AND_ENCRYPTION");
            result.put("tables_requested",
                    tables.size() + compositeTablesMigrated.size());
            result.put("independent_tables_migrated", independentTables.size());
            result.put("parent_tables_migrated",      parentTables.size());
            result.put("child_tables_embedded",       childTables.size());
            result.put("composite_tables_migrated",   compositeTablesMigrated.size());
            result.put("composite_tables_list",       compositeTablesMigrated);
            result.put("relationships_processed",     allRelationships.size());
            result.put("document_count_prediction",   documentPrediction);
            result.put("hybrid_stats",                hybridStats.toJson());

            // Extra M2M result keys (new, non-breaking)
            result.put("many_to_many_junction_tables",  manyToManyJunctionTables);
            result.put("many_to_many_tables_processed", manyToManyJunctionTables.size());

            Map<String, Object> sizeReport = getDocumentSizeReport();
            result.put("document_size_report", sizeReport);

            result.put("cdc_started_before_migration", cdcPreMigrationSuccess > 0);
            result.put("cdc_pre_migration_success",    cdcPreMigrationSuccess);
            result.put("cdc_pre_migration_failed",     cdcPreMigrationFailed.size());
            if (!cdcPreMigrationFailed.isEmpty()) {
                result.put("cdc_pre_migration_failed_tables", cdcPreMigrationFailed);
            }

            result.put("encryption_enabled",  true);
            result.put("encryption_service",  "EnterpriseEncryptionService");
            result.put("pci_enabled",         encryptionService.isPciEnabled());
            result.put("hipaa_enabled",       encryptionService.isHipaaEnabled());
            result.put("pci_fields_count",    encryptionService.getPciKeywords().size());
            result.put("hipaa_fields_count",  encryptionService.getHipaaKeywords().size());

            logger.info(" Migration job {} completed in {} seconds ", jobId, duration);
            logger.info(
                    " FINAL COUNT: {} MySQL rows → {} Couchbase documents (Predicted: {})",
                    totalRowsMigrated.get(), totalDocumentsCreated.get(), totalPredictedDocs);
            logger.info(" ENCRYPTION: Enabled for PCI: {}, HIPAA: {}",
                    encryptionService.isPciEnabled(), encryptionService.isHipaaEnabled());

        } catch (Exception e) {
            progressService.sendError(jobId, "Migration failed: " + e.getMessage());
            logger.error(" Migration job {} failed", jobId, e);
            throw e;
        } finally {
            if (testConn != null && !testConn.isClosed()) {
                testConn.close();
            }
        }

        return result;
    }

    // ======================================================================
    // FIX 4a — NEW PRIVATE HELPER
    // Constructs the Relationship object that ManyToManyRelationshipService
    // expects, by locating the two FK relationships that link junctionTable
    // to tableA and tableB respectively.
    // ======================================================================
    private Relationship buildManyToManyRelationship(
            String junctionTable,
            String tableA,
            String tableB,
            Map<String, Relationship> allRelationships) {

        // FK: junctionTable → tableA
        Relationship relToA = allRelationships.values().stream()
                .filter(r -> junctionTable.equalsIgnoreCase(r.getChildTable())
                        && tableA.equalsIgnoreCase(r.getParentTable()))
                .findFirst()
                .orElse(null);

        // FK: junctionTable → tableB
        Relationship relToB = allRelationships.values().stream()
                .filter(r -> junctionTable.equalsIgnoreCase(r.getChildTable())
                        && tableB.equalsIgnoreCase(r.getParentTable()))
                .findFirst()
                .orElse(null);

        if (relToA == null || relToB == null) {
            logger.warn(
                    " buildManyToManyRelationship: FK not found for "
                    + "junction={} tableA={} tableB={}",
                    junctionTable, tableA, tableB);
            return null;
        }

        Relationship m2mRel = new Relationship();
        m2mRel.setJunctionTable(junctionTable);   // e.g. "student_course"
        m2mRel.setParentTable(tableA);            // e.g. "students"
        m2mRel.setChildTable(tableB);             // e.g. "courses"
        m2mRel.setRelationshipType("MANY_TO_MANY");

        logger.info(" Built M2M Relationship: parentTable={} childTable={} junctionTable={}",
                tableA, tableB, junctionTable);

        return m2mRel;
    }

   
    
    
    
    private Map<String, JsonObject> loadDocumentsFromMySQL(
            Connection conn,
            String tableName) throws SQLException {

        Map<String, JsonObject> documents = new LinkedHashMap<>();

        List<String> columns     = getTableColumnsEnhanced(conn, tableName);
        List<String> primaryKeys = getPrimaryKeyColumns(conn, conn.getCatalog(), tableName);
        String query             = buildDynamicSelectQuery(tableName, columns);

        try (PreparedStatement stmt = conn.prepareStatement(
                query,
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY)) {

            stmt.setFetchSize(1000);

            try (ResultSet rs = stmt.executeQuery()) {
                ResultSetMetaData meta = rs.getMetaData();
                int rowIndex = 0;

                while (rs.next()) {
                    JsonObject doc = createDynamicDocument(rs);

                    String docId;

                    if (primaryKeys != null && primaryKeys.size() > 1) {
                        // ✅ Composite PK — build key from ALL PK columns
                        // student_id=1, course_id=101 → "1::101"
                        // student_id=1, course_id=102 → "1::102" ← no collision
                        // student_id=2, course_id=101 → "2::101" ← no collision
                        StringBuilder compKey = new StringBuilder();
                        for (int i = 0; i < primaryKeys.size(); i++) {
                            if (i > 0) compKey.append("::");
                            Object val = rs.getObject(primaryKeys.get(i));
                            compKey.append(val != null ? val.toString() : "null");
                        }
                        docId = compKey.toString();
                    } else {
                        // Single PK — existing behaviour, unchanged
                        docId = generatePlainDocumentId(rs, primaryKeys, meta);
                    }

                    // Safety net for unexpected collision
                    if (documents.containsKey(docId)) {
                        docId = docId + "::row" + rowIndex;
                        logger.warn(" Duplicate docId in table {}, using fallback: {}",
                                tableName, docId);
                    }

                    documents.put(docId, doc);
                    rowIndex++;
                }
            }
        }

        logger.debug(" loadDocumentsFromMySQL: {} rows loaded from table {}",
                documents.size(), tableName);
        return documents;
    }
    
    
    
    
    
    
    

    
    
    
    
    

  
    
    
    
    
    
    
    
    

   
    public Map<String, Object> migrate(
            String database,
            List<String> tables,
            String bucket,
            String scope,
            String collection) throws Exception {
        return migrate(database, tables, bucket, scope, collection, false);
    }

    private void insertWithRetry(
            Collection collection,
            String docId,
            JsonObject document
    ) throws InterruptedException {

        int maxRetries = 5;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                collection.upsert(docId, document);
                return;
            } catch (TimeoutException | TemporaryFailureException e) {
                logger.warn(" Insert failed for doc {} (attempt {}/{}): {}",
                        docId, attempt, maxRetries, e.getMessage());

                if (attempt == maxRetries) {
                    throw new RuntimeException(" Failed to insert document after retries: " + docId, e);
                }
                Thread.sleep(2000L * attempt);
            }
        }
    }
   
   

    private int testTableDecryption(
            String database,
            String tableName,
            Collection targetCollection,
            int sampleSize) throws Exception {
        int successfulTests = 0;
        try {
            for (int i = 1; i <= sampleSize; i++) {
                String documentId = tableName + "::" + i;
                try {
                    GetResult result = targetCollection.get(documentId);
                    JsonObject encryptedDoc = result.contentAsObject();
                    JsonObject decryptedDoc = encryptionService.decryptDocument(encryptedDoc, documentId);
                    if (verifyFieldsAreDecrypted(decryptedDoc)) {
                        successfulTests++;
                        logger.debug(" Document {} decrypted successfully", documentId);
                    } else {
                        logger.error("  Document {} has encrypted fields", documentId);
                    }
                } catch (DocumentNotFoundException e) {
                    documentId = i + "";
                    try {
                        GetResult result = targetCollection.get(documentId);
                        JsonObject encryptedDoc = result.contentAsObject();
                        JsonObject decryptedDoc = encryptionService.decryptDocument(encryptedDoc, documentId);
                        if (verifyFieldsAreDecrypted(decryptedDoc)) {
                            successfulTests++;
                        }
                    } catch (Exception ex) {
                        logger.debug("  Document {} not found, skipping", documentId);
                    }
                } catch (Exception e) {
                    logger.error("  Error decrypting {}: {}", documentId, e.getMessage());
                }
            }
        } catch (Exception e) {
            logger.error("  Decryption test error for {}: {}", tableName, e.getMessage());
        }
        return successfulTests;
    }

    private boolean verifyFieldsAreDecrypted(JsonObject decryptedDoc) {
        String[] sensitiveFields = {
                "ssn", "email", "credit_card", "pan", "cvv", "cvc",
                "account_number", "phone", "patient_id", "medical_record",
                "diagnosis", "treatment", "social_security"
        };
        for (String field : sensitiveFields) {
            if (decryptedDoc.containsKey(field)) {
                Object value = decryptedDoc.get(field);
                if (value instanceof String) {
                    String strValue = (String) value;
                    if (isLikelyEncrypted(strValue)) {
                        logger.warn("  Field '{}' is still encrypted ({} chars)", field, strValue.length());
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private boolean isLikelyEncrypted(String str) {
        if (str == null || str.length() < 20) {
            return false;
        }
        return str.length() > 30 &&
                str.matches("^[A-Za-z0-9+/=]+$") &&
                !str.contains(" ") &&
                !str.contains("@") &&
                !str.contains("-") &&
                !str.contains(".");
    }

    public Map<String, Object> migrateTableDirect(
            String database,
            String tableName,
            String bucket,
            String scope,
            String collection) throws Exception {

        long startTime = System.currentTimeMillis();
        String jobId = "DIRECT_" + System.currentTimeMillis();

        logger.info(" DIRECT migration (SAME_AS_SOURCE): {} → {}.{}.{}", tableName, bucket, scope, collection);

        MariadbConnectionRequestDTO mysqlConfig = mySQLConnectionService.getStoredConnectionConfig();

        if (mysqlConfig == null) {
            throw new RuntimeException("MySQL connection not established. Please test MySQL connection first.");
        }

        initializeConnectionConfig(mysqlConfig, database);

        Connection conn = createConnection();

        try {
            Collection targetCollection = couchbaseConnectionService.getCluster()
                    .bucket(bucket)
                    .scope(scope)
                    .collection(collection);

            logger.info(" Connected to Couchbase collection: {}.{}.{}", bucket, scope, collection);

            long totalRows = getTotalRowCount(conn, tableName);
            logger.info(" Table {} has {} rows", tableName, totalRows);

           
            this.totalTablesToMigrate = 1;

            if (totalRows == 0) {
                Map<String, Object> result = new HashMap<>();
                result.put("success", true);
                result.put("table", tableName);
                result.put("mysql_rows_processed", 0);
                result.put("couchbase_documents_created", 0);
                result.put("mode", "SAME_AS_SOURCE");
                result.put("message", "Table is empty");
                return result;
            }

            List<String> allTables = new ArrayList<>();
            DatabaseMetaData metaData = conn.getMetaData();

            try (ResultSet rs = metaData.getTables(database, null, "%", new String[]{"TABLE"})) {
                while (rs.next()) {
                    allTables.add(rs.getString("TABLE_NAME"));
                }
            }

            Map<String, Relationship> relationships =
                    relationshipDetector.detectAllRelationships(conn, database, allTables);

            if (!relationships.isEmpty()) {
                logger.info(" SAME_AS_SOURCE detected {} relationships in database", relationships.size());
            } else {
                logger.info(" SAME_AS_SOURCE no relationships detected");
            }

            
            boolean cdcStartedBeforeMigration = false;
            try {
                migrationStateTracker.startMigration(database, tableName, totalRows);
                cdcService.startCDC(database, tableName, bucket, scope, collection);
                cdcStartedBeforeMigration = true;
                logger.info("CDC started BEFORE migration: {}.{} → {}.{}.{}",
                        database, tableName, bucket, scope, collection);
            } catch (Exception e) {
                logger.warn(" Failed to start CDC before migration for {}.{}: {}",
                        database, tableName, e.getMessage());
            }

           
            long documentsCreated = migrateTableStandalone(
                    database,
                    tableName,
                    targetCollection,
                    jobId,
                    totalRows
            );

            try {
                migrationStateTracker.completeMigration(database, tableName);
            } catch (Exception e) {
                logger.warn(" Failed to complete migration tracking: {}", e.getMessage());
            }

            long endTime = System.currentTimeMillis();
            double duration = (endTime - startTime) / 1000.0;

            Map<String, Object> result = new HashMap<>();
            result.put("success", true);
            result.put("table", tableName);
            result.put("database", database);
            result.put("bucket", bucket);
            result.put("scope", scope);
            result.put("collection", collection);
            result.put("mysql_rows_processed", totalRows);
            result.put("couchbase_documents_created", documentsCreated);
            result.put("duration_seconds", duration);
            result.put("mode", "SAME_AS_SOURCE");
            result.put("cdc_enabled", cdcStartedBeforeMigration);

            logger.info(" SAME_AS_SOURCE migration completed: {} → {} documents in {}s",
                    tableName, documentsCreated, duration);

            return result;

        } finally {
            closeConnection(conn);
        }
    }

    private long migrateTableStandalone(
            String database,
            String tableName,
            Collection targetCollection,
            String jobId,
            long tableTotalDocuments
    ) throws Exception {
        return migrateTableStandalone(
                database,
                tableName,
                targetCollection,
                jobId,
                tableTotalDocuments,
                tableTotalDocuments,
                tableTotalDocuments
        );
    }

  
   

    
//    private long migrateTableStandalone(
//            String database,
//            String tableName,
//            Collection targetCollection,
//            String jobId,
//            long tableTotalDocuments,
//            long totalRowsAcrossAllTables,
//            long predictedDocuments
//    ) throws Exception {
//
//        logger.info(" Starting migration for table: {} | TotalRows: {} | PredictedDocs: {}",
//                tableName, totalRowsAcrossAllTables, predictedDocuments);
//
//        // ── CHECKPOINT ──────────────────────────────────────────────────────────
//        String transferId = jobId + "_" + tableName;
//        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);
//
//        if (checkpoint == null) {
//            checkpoint = new MigrationCheckpointEntity(jobId, database, tableName);
//            checkpoint.setTotalRows(tableTotalDocuments);
//            checkpoint.setBatchSize(BATCH_SIZE);
//            checkpoint.setBucket(targetCollection.bucketName());
//            checkpoint.setScope(targetCollection.scopeName());
//            checkpoint.setCollection(targetCollection.name());
//            checkpointService.createCheckpoint(checkpoint);
//            logger.info(" Created new checkpoint for standalone table: {}", transferId);
//        } else {
//            logger.info(" Loaded existing checkpoint for standalone table: {} (rows migrated: {}/{})",
//                    transferId, checkpoint.getRowsMigrated(), checkpoint.getTotalRows());
//        }
//
//        // ── SHARED ATOMIC COUNTERS (survive across retry iterations) ─────────────
//        final AtomicLong successfullyMigratedRows = new AtomicLong(checkpoint.getRowsMigrated());
//        final AtomicLong tableDocumentsCreated    = new AtomicLong(checkpoint.getDocumentsMigrated());
//
//        final MigrationCheckpointEntity finalCheckpoint = checkpoint;
//
//        final long tableStartTime = System.currentTimeMillis();
//        final AtomicLong lastSpeedUpdateTime   = new AtomicLong(tableStartTime);
//        final AtomicLong lastSpeedDocCount     = new AtomicLong(0);
//        final AtomicInteger currentCalculatedSpeed = new AtomicInteger(0);
//
//        // ── INITIAL TABLE_START WS MESSAGE ──────────────────────────────────────
//        if (!showCumulativeProgressOnly) {
//            Map<String, Object> startMsg = new HashMap<>();
//            startMsg.put("type",               "TABLE_START");
//            startMsg.put("jobId",              jobId);
//            startMsg.put("table",              tableName);
//            startMsg.put("migrated",           checkpoint.getRowsMigrated());
//            startMsg.put("total",              tableTotalDocuments);
//            startMsg.put("totalRows",          totalRowsAcrossAllTables);
//            startMsg.put("predictedDocuments", predictedDocuments);
//            startMsg.put("timestamp",          Instant.now().toString());
//            progressService.sendMessage(startMsg);
//        }
//
//        // ════════════════════════════════════════════════════════════════════════
//        // OUTER RETRY LOOP
//        // Keeps iterating until every row has been confirmed inserted.
//        // On network failure: hadFailure=true → sleep 5s → retry from last
//        // confirmed offset (successfullyMigratedRows.get()).
//        // ════════════════════════════════════════════════════════════════════════
//        while (successfullyMigratedRows.get() < tableTotalDocuments) {
//
//            long resumeOffset = successfullyMigratedRows.get();
//            logger.info(" [{}] (Re)starting standalone migration from row {}/{} ...",
//                    tableName, resumeOffset, tableTotalDocuments);
//
//            AtomicBoolean hadFailure = new AtomicBoolean(false);
//
//            ExecutorService executor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
//            Semaphore semaphore      = new Semaphore(THREAD_POOL_SIZE);
//
//            try (Connection mainConnection = createConnection()) {
//
//                List<String> primaryKeys = getPrimaryKeyColumns(mainConnection, database, tableName);
//                List<String> columns     = getTableColumnsEnhanced(mainConnection, tableName);
//                String baseQuery         = buildDynamicSelectQuery(tableName, columns);
//
//                // ── BATCH SUBMISSION LOOP ─────────────────────────────────────
//                for (long offset = resumeOffset; offset < tableTotalDocuments; offset += BATCH_SIZE) {
//
//                    if (shouldStop) {
//                        logger.warn(" Migration stopped by user at row {}", successfullyMigratedRows.get());
//                        finalCheckpoint.setStatus("STOPPED");
//                        checkpointService.updateCheckpoint(finalCheckpoint);
//                        executor.shutdownNow();
//                        return tableDocumentsCreated.get();
//                    }
//
//                    semaphore.acquire();
//
//                    final long currentOffset    = offset;
//                    final long currentBatchSize = Math.min(BATCH_SIZE, tableTotalDocuments - offset);
//
//                    executor.submit(() -> {
//                        Connection conn = null;
//                        try {
//                            conn = createConnection();
//
//                            String query = baseQuery + " LIMIT " + currentBatchSize + " OFFSET " + currentOffset;
//
//                            try (PreparedStatement stmt = conn.prepareStatement(
//                                    query,
//                                    ResultSet.TYPE_FORWARD_ONLY,
//                                    ResultSet.CONCUR_READ_ONLY)) {
//
//                                stmt.setFetchSize(5000);
//                                ResultSet rs = stmt.executeQuery();
//                                ResultSetMetaData meta = rs.getMetaData();
//
//                                List<JsonObject> docs   = new ArrayList<>();
//                                List<String>     docIds = new ArrayList<>();
//
//                                while (rs.next()) {
//
//                                    String docId = generatePlainDocumentId(rs, primaryKeys, meta);
//
//                                    if (!shouldMigrateRowWithCDC(database, tableName, docId)) continue;
//
//                                    // ── SKIP already-migrated rows (idempotency) ─────
//                                    if (migrationStateTracker.isRowMigrated(database, tableName, docId)) {
//                                        successfullyMigratedRows.incrementAndGet();
//                                        continue;
//                                    }
//
//                                    JsonObject doc = createDynamicDocument(rs);
//                                    doc = encryptionService.decryptDocument(doc, docId);
//
//                                    docs.add(doc);
//                                    docIds.add(docId);
//
//                                    if (docs.size() >= BULK_INSERT_SIZE) {
//
//                                        int inserted = bulkInsertDocuments(targetCollection, docs, docIds, tableName);
//
//                                        // ── MARK MIGRATED AFTER CONFIRMED INSERT ─────
//                                        for (int i = 0; i < docIds.size(); i++) {
//                                            migrationStateTracker.markRowMigrated(database, tableName, docIds.get(i));
//                                        }
//                                        long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//
//                                        docs.clear();
//                                        docIds.clear();
//
//                                        long tableDocs  = tableDocumentsCreated.addAndGet(inserted);
//                                        long globalDocs = globalDocumentsMigrated.addAndGet(inserted);
//                                        long globalRows = totalRowsMigrated.addAndGet(inserted);
//                                        
//                                        
//                                        
//                                        long displayDocs  = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
//                                        long displayTotal = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : predictedDocuments;
//
//                                        // Persist checkpoint every 100 rows
//                                        finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                        if (migratedRows % 100 == 0) {
//                                            checkpointService.updateCheckpoint(finalCheckpoint);
//                                        }
//
//                                        // Speed calculation
//                                        long now = System.currentTimeMillis();
//                                        long timeSinceLastUpdate = now - lastSpeedUpdateTime.get();
//                                        if (timeSinceLastUpdate >= 1000) {
//                                            long docsDiff = globalDocs - lastSpeedDocCount.get();
//                                            int  speed    = (int) ((docsDiff * 1000) / timeSinceLastUpdate);
//                                            currentCalculatedSpeed.set(speed);
//                                            lastSpeedUpdateTime.set(now);
//                                            lastSpeedDocCount.set(globalDocs);
//                                        }
//                                        if (currentCalculatedSpeed.get() == 0) {
//                                            long elapsed = now - tableStartTime;
//                                            if (elapsed > 0) {
//                                                currentCalculatedSpeed.set((int) ((globalDocs * 1000) / elapsed));
//                                            }
//                                        }
//
//                                        // WebSocket progress
//                                        if (!showCumulativeProgressOnly) {
//                                            Map<String, Object> tableProgress = new HashMap<>();
//                                            tableProgress.put("type",      "TABLE_PROGRESS");
//                                            tableProgress.put("jobId",     jobId);
//                                            tableProgress.put("table",     tableName);
//                                            tableProgress.put("migrated",  tableDocs);
//                                            tableProgress.put("total",     tableTotalDocuments);
//                                            tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                            tableProgress.put("timestamp", Instant.now().toString());
//                                            progressService.sendMessage(tableProgress);
//                                        }
//
//                                        progressService.sendOverallProgress(
//                                                jobId,
//                                                globalRows,
//                                                totalRowsAcrossAllTables,
//                                                globalDocs,
//                                                predictedDocuments,
//                                                currentCalculatedSpeed.get(),
//                                                completedTables.get(),
//                                                totalTablesToMigrate
//                                        );
//
//                                        logger.debug(" BATCH PROGRESS: Rows={}/{} | Docs={}/{} | Speed={} | Tables={}/{}",
//                                                globalRows, totalRowsAcrossAllTables,
//                                                globalDocs, predictedDocuments,
//                                                currentCalculatedSpeed.get(),
//                                                completedTables.get(), totalTablesToMigrate);
//                                    }
//                                }
//
//                                // ── FLUSH REMAINING DOCS IN BATCH ─────────────────
//                                if (!docs.isEmpty()) {
//
//                                    int inserted = bulkInsertDocuments(targetCollection, docs, docIds, tableName);
//
//                                    // ── MARK MIGRATED AFTER CONFIRMED INSERT ─────────
//                                    for (int i = 0; i < docIds.size(); i++) {
//                                        migrationStateTracker.markRowMigrated(database, tableName, docIds.get(i));
//                                    }
//                                    long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//
//                                    long tableDocs  = tableDocumentsCreated.addAndGet(inserted);
//                                    long globalDocs = globalDocumentsMigrated.addAndGet(inserted);
//                                    long globalRows = totalRowsMigrated.addAndGet(inserted);
//
//                                    // Persist checkpoint
//                                    finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                    checkpointService.updateCheckpoint(finalCheckpoint);
//
//                                    long now         = System.currentTimeMillis();
//                                    long totalElapsed = now - tableStartTime;
//                                    int finalSpeed   = totalElapsed > 0
//                                            ? (int) ((tableDocs * 1000) / totalElapsed)
//                                            : currentCalculatedSpeed.get();
//                                    if (finalSpeed > 0) currentCalculatedSpeed.set(finalSpeed);
//
//                                    if (!showCumulativeProgressOnly) {
//                                        Map<String, Object> tableProgress = new HashMap<>();
//                                        tableProgress.put("type",      "TABLE_PROGRESS");
//                                        tableProgress.put("jobId",     jobId);
//                                        tableProgress.put("table",     tableName);
//                                        tableProgress.put("migrated",  tableDocs);
//                                        tableProgress.put("total",     tableTotalDocuments);
//                                        tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                        tableProgress.put("timestamp", Instant.now().toString());
//                                        progressService.sendMessage(tableProgress);
//                                    }
//
//                                    progressService.sendOverallProgress(
//                                            jobId,
//                                            globalRows,
//                                            totalRowsAcrossAllTables,
//                                            globalDocs,
//                                            predictedDocuments,
//                                            currentCalculatedSpeed.get(),
//                                            completedTables.get(),
//                                            totalTablesToMigrate
//                                    );
//                                }
//
//                            }
//
//                        } catch (Exception e) {
//                            logger.error(" Batch failed for table {} at offset {}: {}",
//                                    tableName, currentOffset, e.getMessage());
//                            hadFailure.set(true);  // ← triggers outer loop retry
//                        } finally {
//                            closeConnection(conn);
//                            semaphore.release();
//                        }
//                    });
//                }
//
//                executor.shutdown();
//                executor.awaitTermination(12, TimeUnit.HOURS);
//
//            } catch (Exception e) {
//                logger.error(" Connection error during migration of table {}: {}", tableName, e.getMessage());
//                hadFailure.set(true);
//            }
//
//            // ── POST-ITERATION CHECK ───────────────────────────────────────────
//            if (successfullyMigratedRows.get() >= tableTotalDocuments) {
//                break; // 100% done
//            }
//
//            if (shouldStop) {
//                logger.info(" Stop requested, exiting retry loop for table {}", tableName);
//                break;
//            }
//
//            if (hadFailure.get()) {
//                logger.warn(" Table {} incomplete ({}/{}), retrying in 5 seconds ...",
//                        tableName, successfullyMigratedRows.get(), tableTotalDocuments);
//                Thread.sleep(5000);
//            }
//        }
//
//        // ── markCompleted ONLY called here — AFTER while-loop exits ─────────────
////        checkpointService.markCompleted(transferId);
////        logger.info(" Checkpoint marked COMPLETED for table: {}", transferId);
//        
//        
//     // ── RETRY PERSISTENTLY FAILED DOCS (FINAL ATTEMPT) ─────────────────────
//        int recovered = retryPersistentlyFailedDocuments(targetCollection, tableName, jobId);
//        if (recovered > 0) {
//            logger.info("✅ Recovered {} additional documents for table: {}", recovered, tableName);
//            
//            // Update checkpoint with recovered docs
//            long finalMigrated = successfullyMigratedRows.addAndGet(recovered);
//            long finalDocs = tableDocumentsCreated.addAndGet(recovered);
//            globalDocumentsMigrated.addAndGet(recovered);
//            totalRowsMigrated.addAndGet(recovered);
//            
//            finalCheckpoint.updateProgress(finalMigrated, finalMigrated, finalDocs);
//            checkpointService.updateCheckpoint(finalCheckpoint);
//        }
//
//        // ── markCompleted ONLY called here — AFTER retry attempts ──────────────
//        checkpointService.markCompleted(transferId);
//        logger.info("✅ Checkpoint marked COMPLETED for table: {}", transferId);
//        
//
//       
//
//        // ── FINAL TABLE_COMPLETE WS MESSAGE ─────────────────────────────────────
//        if (!showCumulativeProgressOnly) {
//            long tableEndTime  = System.currentTimeMillis();
//            long tableDuration = (tableEndTime - tableStartTime) / 1000;
//            int  avgSpeed      = tableDuration > 0 ? (int) (tableDocumentsCreated.get() / tableDuration) : 0;
//
//            Map<String, Object> completeMsg = new HashMap<>();
//            completeMsg.put("type",             "TABLE_COMPLETE");
//            completeMsg.put("jobId",            jobId);
//            completeMsg.put("table",            tableName);
//            completeMsg.put("documentsCreated", tableDocumentsCreated.get());
//            completeMsg.put("durationSeconds",  tableDuration);
//            completeMsg.put("avgSpeed",         avgSpeed);
//            completeMsg.put("timestamp",        Instant.now().toString());
//            progressService.sendMessage(completeMsg);
//
//            logger.info(" Table {} completed: {} docs in {}s @ {} docs/sec",
//                    tableName, tableDocumentsCreated.get(), tableDuration, avgSpeed);
//        }
//
//        return tableDocumentsCreated.get();
//    }

    
//    new
//    private long migrateTableStandalone(
//            String database,
//            String tableName,
//            Collection targetCollection,
//            String jobId,
//            long tableTotalDocuments,
//            long totalRowsAcrossAllTables,
//            long predictedDocuments
//    ) throws Exception {
//
//        logger.info(" Starting migration for table: {} | TotalRows: {} | PredictedDocs: {}",
//                tableName, totalRowsAcrossAllTables, predictedDocuments);
//
//        String transferId = jobId + "_" + tableName;
//        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);
//
//        if (checkpoint == null) {
//            checkpoint = new MigrationCheckpointEntity(jobId, database, tableName);
//            checkpoint.setTotalRows(tableTotalDocuments);
//            checkpoint.setBatchSize(BATCH_SIZE);
//            checkpoint.setBucket(targetCollection.bucketName());
//            checkpoint.setScope(targetCollection.scopeName());
//            checkpoint.setCollection(targetCollection.name());
//            checkpointService.createCheckpoint(checkpoint);
//            logger.info(" Created new checkpoint for standalone table: {}", transferId);
//        } else {
//            logger.info(" Loaded existing checkpoint for standalone table: {} (rows migrated: {}/{})",
//                    transferId, checkpoint.getRowsMigrated(), checkpoint.getTotalRows());
//        }
//
//        final AtomicLong successfullyMigratedRows = new AtomicLong(checkpoint.getRowsMigrated());
//        final AtomicLong tableDocumentsCreated    = new AtomicLong(checkpoint.getDocumentsMigrated());
//        final MigrationCheckpointEntity finalCheckpoint = checkpoint;
//
//        final long tableStartTime = System.currentTimeMillis();
//        final AtomicLong lastSpeedUpdateTime      = new AtomicLong(tableStartTime);
//        final AtomicLong lastSpeedDocCount        = new AtomicLong(0);
//        final AtomicInteger currentCalculatedSpeed = new AtomicInteger(0);
//
//        if (!showCumulativeProgressOnly) {
//            Map<String, Object> startMsg = new HashMap<>();
//            startMsg.put("type",               "TABLE_START");
//            startMsg.put("jobId",              jobId);
//            startMsg.put("table",              tableName);
//            startMsg.put("migrated",           checkpoint.getRowsMigrated());
//            startMsg.put("total",              tableTotalDocuments);
//            startMsg.put("totalRows",          totalRowsAcrossAllTables);
//            startMsg.put("predictedDocuments", predictedDocuments);
//            startMsg.put("timestamp",          Instant.now().toString());
//            progressService.sendMessage(startMsg);
//        }
//
//        while (successfullyMigratedRows.get() < tableTotalDocuments) {
//
//            long resumeOffset = successfullyMigratedRows.get();
//            logger.info(" [{}] (Re)starting standalone migration from row {}/{} ...",
//                    tableName, resumeOffset, tableTotalDocuments);
//
//            AtomicBoolean hadFailure = new AtomicBoolean(false);
//            ExecutorService executor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
//            Semaphore semaphore      = new Semaphore(THREAD_POOL_SIZE);
//
//            try (Connection mainConnection = createConnection()) {
//
//                List<String> primaryKeys = getPrimaryKeyColumns(mainConnection, database, tableName);
//                List<String> columns     = getTableColumnsEnhanced(mainConnection, tableName);
//                String baseQuery         = buildDynamicSelectQuery(tableName, columns);
//
//                for (long offset = resumeOffset; offset < tableTotalDocuments; offset += BATCH_SIZE) {
//
//                    if (shouldStop) {
//                        logger.warn(" Migration stopped by user at row {}", successfullyMigratedRows.get());
//                        finalCheckpoint.setStatus("STOPPED");
//                        checkpointService.updateCheckpoint(finalCheckpoint);
//                        executor.shutdownNow();
//                        return tableDocumentsCreated.get();
//                    }
//
//                    semaphore.acquire();
//
//                    final long currentOffset    = offset;
//                    final long currentBatchSize = Math.min(BATCH_SIZE, tableTotalDocuments - offset);
//
//                    executor.submit(() -> {
//                        Connection conn = null;
//                        try {
//                            conn = createConnection();
//
//                            String query = baseQuery + " LIMIT " + currentBatchSize + " OFFSET " + currentOffset;
//
//                            try (PreparedStatement stmt = conn.prepareStatement(
//                                    query,
//                                    ResultSet.TYPE_FORWARD_ONLY,
//                                    ResultSet.CONCUR_READ_ONLY)) {
//
//                                stmt.setFetchSize(5000);
//                                ResultSet rs = stmt.executeQuery();
//                                ResultSetMetaData meta = rs.getMetaData();
//
//                                List<JsonObject> docs   = new ArrayList<>();
//                                List<String>     docIds = new ArrayList<>();
//
//                                while (rs.next()) {
//
//                                    String docId = generatePlainDocumentId(rs, primaryKeys, meta);
//
//                                    if (!shouldMigrateRowWithCDC(database, tableName, docId)) continue;
//
//                                    if (migrationStateTracker.isRowMigrated(database, tableName, docId)) {
//                                        successfullyMigratedRows.incrementAndGet();
//                                        continue;
//                                    }
//
//                                    JsonObject doc = createDynamicDocument(rs);
//                                    doc = encryptionService.decryptDocument(doc, docId);
//
//                                    docs.add(doc);
//                                    docIds.add(docId);
//
//                                    if (docs.size() >= BULK_INSERT_SIZE) {
//
//                                        int inserted = bulkInsertDocuments(targetCollection, docs, docIds, tableName);
//
//                                        for (int i = 0; i < docIds.size(); i++) {
//                                            migrationStateTracker.markRowMigrated(database, tableName, docIds.get(i));
//                                        }
//                                        long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//
//                                        docs.clear();
//                                        docIds.clear();
//
//                                        long tableDocs  = tableDocumentsCreated.addAndGet(inserted);
//                                        long globalDocs = globalDocumentsMigrated.addAndGet(inserted);
//                                        long globalRows = totalRowsMigrated.addAndGet(inserted);
//
//                                        // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
//                                        
////                                        long displayDocs  = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
////                                        long displayTotal = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : predictedDocuments;
//                                        
//                                     // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
//                                        long displayDocs      = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
//                                        long displayTotal     = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : predictedDocuments;
//                                        long displayTotalRows = (sameAsSourceTotalMysqlRows > 0) ? sameAsSourceTotalMysqlRows : totalRowsAcrossAllTables;
//
//                                        finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                        if (migratedRows % 100 == 0) {
//                                            checkpointService.updateCheckpoint(finalCheckpoint);
//                                        }
//
//                                        long now = System.currentTimeMillis();
//                                        long timeSinceLastUpdate = now - lastSpeedUpdateTime.get();
//                                        if (timeSinceLastUpdate >= 1000) {
//                                            long docsDiff = globalDocs - lastSpeedDocCount.get();
//                                            int  speed    = (int) ((docsDiff * 1000) / timeSinceLastUpdate);
//                                            currentCalculatedSpeed.set(speed);
//                                            lastSpeedUpdateTime.set(now);
//                                            lastSpeedDocCount.set(globalDocs);
//                                        }
//                                        if (currentCalculatedSpeed.get() == 0) {
//                                            long elapsed = now - tableStartTime;
//                                            if (elapsed > 0) {
//                                                currentCalculatedSpeed.set((int) ((globalDocs * 1000) / elapsed));
//                                            }
//                                        }
//
//                                        if (!showCumulativeProgressOnly) {
//                                            Map<String, Object> tableProgress = new HashMap<>();
//                                            tableProgress.put("type",      "TABLE_PROGRESS");
//                                            tableProgress.put("jobId",     jobId);
//                                            tableProgress.put("table",     tableName);
//                                            tableProgress.put("migrated",  tableDocs);
//                                            tableProgress.put("total",     tableTotalDocuments);
//                                            tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                            tableProgress.put("timestamp", Instant.now().toString());
//                                            progressService.sendMessage(tableProgress);
//                                        }
//
//                                        progressService.sendOverallProgress(
//                                                jobId,
//                                                globalRows,
//                                                totalRowsAcrossAllTables,
//                                                displayDocs,   // ← GLOBAL COUNTER
//                                                displayTotal,  // ← GLOBAL TOTAL
//                                                currentCalculatedSpeed.get(),
//                                                completedTables.get(),
//                                                totalTablesToMigrate
//                                        );
//
//                                        logger.debug(" BATCH PROGRESS: Rows={}/{} | Docs={}/{} | Speed={} | Tables={}/{}",
//                                                globalRows, totalRowsAcrossAllTables,
//                                                displayDocs, displayTotal,
//                                                currentCalculatedSpeed.get(),
//                                                completedTables.get(), totalTablesToMigrate);
//                                    }
//                                }
//
//                                // ── FLUSH REMAINING DOCS ──────────────────────────
//                                if (!docs.isEmpty()) {
//
//                                    int inserted = bulkInsertDocuments(targetCollection, docs, docIds, tableName);
//
//                                    for (int i = 0; i < docIds.size(); i++) {
//                                        migrationStateTracker.markRowMigrated(database, tableName, docIds.get(i));
//                                    }
//                                    long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//
//                                    long tableDocs  = tableDocumentsCreated.addAndGet(inserted);
//                                    long globalDocs = globalDocumentsMigrated.addAndGet(inserted);
//                                    long globalRows = totalRowsMigrated.addAndGet(inserted);
//
//                                    // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
//                                    long displayDocs  = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
//                                    long displayTotal = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : predictedDocuments;
//
//                                    finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                    checkpointService.updateCheckpoint(finalCheckpoint);
//
//                                    long now          = System.currentTimeMillis();
//                                    long totalElapsed = now - tableStartTime;
//                                    int finalSpeed    = totalElapsed > 0
//                                            ? (int) ((tableDocs * 1000) / totalElapsed)
//                                            : currentCalculatedSpeed.get();
//                                    if (finalSpeed > 0) currentCalculatedSpeed.set(finalSpeed);
//
//                                    if (!showCumulativeProgressOnly) {
//                                        Map<String, Object> tableProgress = new HashMap<>();
//                                        tableProgress.put("type",      "TABLE_PROGRESS");
//                                        tableProgress.put("jobId",     jobId);
//                                        tableProgress.put("table",     tableName);
//                                        tableProgress.put("migrated",  tableDocs);
//                                        tableProgress.put("total",     tableTotalDocuments);
//                                        tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                        tableProgress.put("timestamp", Instant.now().toString());
//                                        progressService.sendMessage(tableProgress);
//                                    }
//
////                                    progressService.sendOverallProgress(
////                                            jobId,
////                                            globalRows,
////                                            totalRowsAcrossAllTables,
////                                            displayDocs,   // ← GLOBAL COUNTER
////                                            displayTotal,  // ← GLOBAL TOTAL
////                                            currentCalculatedSpeed.get(),
////                                            completedTables.get(),
////                                            totalTablesToMigrate
////                                    );
//                                    
//                                    progressService.sendOverallProgress(
//                                    	    jobId,
//                                    	    globalRows,
//                                    	    displayTotalRows,   // ← FIXED
//                                    	    displayDocs,
//                                    	    displayTotal,
//                                    	    currentCalculatedSpeed.get(),
//                                    	    completedTables.get(),
//                                    	    totalTablesToMigrate
//                                    	);
//                                }
//                            }
//
//                        } catch (Exception e) {
//                            logger.error(" Batch failed for table {} at offset {}: {}",
//                                    tableName, currentOffset, e.getMessage());
//                            hadFailure.set(true);
//                        } finally {
//                            closeConnection(conn);
//                            semaphore.release();
//                        }
//                    });
//                }
//
//                executor.shutdown();
//                executor.awaitTermination(12, TimeUnit.HOURS);
//
//            } catch (Exception e) {
//                logger.error(" Connection error during migration of table {}: {}", tableName, e.getMessage());
//                hadFailure.set(true);
//            }
//
//            if (successfullyMigratedRows.get() >= tableTotalDocuments) {
//                break;
//            }
//
//            if (shouldStop) {
//                logger.info(" Stop requested, exiting retry loop for table {}", tableName);
//                break;
//            }
//
//            if (hadFailure.get()) {
//                logger.warn(" Table {} incomplete ({}/{}), retrying in 5 seconds ...",
//                        tableName, successfullyMigratedRows.get(), tableTotalDocuments);
//                Thread.sleep(5000);
//            }
//        }
//
//        int recovered = retryPersistentlyFailedDocuments(targetCollection, tableName, jobId);
//        if (recovered > 0) {
//            logger.info(" Recovered {} additional documents for table: {}", recovered, tableName);
//            long finalMigrated = successfullyMigratedRows.addAndGet(recovered);
//            long finalDocs = tableDocumentsCreated.addAndGet(recovered);
//            globalDocumentsMigrated.addAndGet(recovered);
//            totalRowsMigrated.addAndGet(recovered);
//            finalCheckpoint.updateProgress(finalMigrated, finalMigrated, finalDocs);
//            checkpointService.updateCheckpoint(finalCheckpoint);
//        }
//
//        checkpointService.markCompleted(transferId);
//        logger.info(" Checkpoint marked COMPLETED for table: {}", transferId);
//
//        if (!showCumulativeProgressOnly) {
//            long tableEndTime  = System.currentTimeMillis();
//            long tableDuration = (tableEndTime - tableStartTime) / 1000;
//            int  avgSpeed      = tableDuration > 0 ? (int) (tableDocumentsCreated.get() / tableDuration) : 0;
//
//            Map<String, Object> completeMsg = new HashMap<>();
//            completeMsg.put("type",             "TABLE_COMPLETE");
//            completeMsg.put("jobId",            jobId);
//            completeMsg.put("table",            tableName);
//            completeMsg.put("documentsCreated", tableDocumentsCreated.get());
//            completeMsg.put("durationSeconds",  tableDuration);
//            completeMsg.put("avgSpeed",         avgSpeed);
//            completeMsg.put("timestamp",        Instant.now().toString());
//            progressService.sendMessage(completeMsg);
//
//            logger.info(" Table {} completed: {} docs in {}s @ {} docs/sec",
//                    tableName, tableDocumentsCreated.get(), tableDuration, avgSpeed);
//        }
//
//        return tableDocumentsCreated.get();
//    } 
//    
    
    
    
    private long migrateTableStandalone(
            String database,
            String tableName,
            Collection targetCollection,
            String jobId,
            long tableTotalDocuments,
            long totalRowsAcrossAllTables,
            long predictedDocuments
    ) throws Exception {

        logger.info(" Starting migration for table: {} | TotalRows: {} | PredictedDocs: {}",
                tableName, totalRowsAcrossAllTables, predictedDocuments);

        String transferId = jobId + "_" + tableName;
        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);

        if (checkpoint == null) {
            checkpoint = new MigrationCheckpointEntity(jobId, database, tableName);
            checkpoint.setTotalRows(tableTotalDocuments);
            checkpoint.setBatchSize(BATCH_SIZE);
            checkpoint.setBucket(targetCollection.bucketName());
            checkpoint.setScope(targetCollection.scopeName());
            checkpoint.setCollection(targetCollection.name());
            checkpointService.createCheckpoint(checkpoint);
            logger.info(" Created new checkpoint for standalone table: {}", transferId);
        } else {
            logger.info(" Loaded existing checkpoint for standalone table: {} (rows migrated: {}/{})",
                    transferId, checkpoint.getRowsMigrated(), checkpoint.getTotalRows());
        }

        final AtomicLong successfullyMigratedRows = new AtomicLong(checkpoint.getRowsMigrated());
        final AtomicLong tableDocumentsCreated    = new AtomicLong(checkpoint.getDocumentsMigrated());
        final MigrationCheckpointEntity finalCheckpoint = checkpoint;

        final long tableStartTime = System.currentTimeMillis();
        final AtomicLong lastSpeedUpdateTime      = new AtomicLong(tableStartTime);
        final AtomicLong lastSpeedDocCount        = new AtomicLong(0);
        final AtomicInteger currentCalculatedSpeed = new AtomicInteger(0);

        if (!showCumulativeProgressOnly) {
            Map<String, Object> startMsg = new HashMap<>();
            startMsg.put("type",               "TABLE_START");
            startMsg.put("jobId",              jobId);
            startMsg.put("table",              tableName);
            startMsg.put("migrated",           checkpoint.getRowsMigrated());
            startMsg.put("total",              tableTotalDocuments);
            startMsg.put("totalRows",          totalRowsAcrossAllTables);
            startMsg.put("predictedDocuments", predictedDocuments);
            startMsg.put("timestamp",          Instant.now().toString());
            progressService.sendMessage(startMsg);
        }

        while (successfullyMigratedRows.get() < tableTotalDocuments) {

            long resumeOffset = successfullyMigratedRows.get();
            logger.info(" [{}] (Re)starting standalone migration from row {}/{} ...",
                    tableName, resumeOffset, tableTotalDocuments);

            AtomicBoolean hadFailure = new AtomicBoolean(false);
            ExecutorService executor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
            Semaphore semaphore      = new Semaphore(THREAD_POOL_SIZE);

            try (Connection mainConnection = createConnection()) {

                List<String> primaryKeys = getPrimaryKeyColumns(mainConnection, database, tableName);
                List<String> columns     = getTableColumnsEnhanced(mainConnection, tableName);
                String baseQuery         = buildDynamicSelectQuery(tableName, columns);

                for (long offset = resumeOffset; offset < tableTotalDocuments; offset += BATCH_SIZE) {

                    if (shouldStop) {
                        logger.warn(" Migration stopped by user at row {}", successfullyMigratedRows.get());
                        finalCheckpoint.setStatus("STOPPED");
                        checkpointService.updateCheckpoint(finalCheckpoint);
                        executor.shutdownNow();
                        return tableDocumentsCreated.get();
                    }

                    semaphore.acquire();

                    final long currentOffset    = offset;
                    final long currentBatchSize = Math.min(BATCH_SIZE, tableTotalDocuments - offset);

                    executor.submit(() -> {
                        Connection conn = null;
                        try {
                            conn = createConnection();

                            String query = baseQuery + " LIMIT " + currentBatchSize + " OFFSET " + currentOffset;

                            try (PreparedStatement stmt = conn.prepareStatement(
                                    query,
                                    ResultSet.TYPE_FORWARD_ONLY,
                                    ResultSet.CONCUR_READ_ONLY)) {

                                stmt.setFetchSize(5000);
                                ResultSet rs = stmt.executeQuery();
                                ResultSetMetaData meta = rs.getMetaData();

                                List<JsonObject> docs   = new ArrayList<>();
                                List<String>     docIds = new ArrayList<>();

                                while (rs.next()) {

                                    String docId = generatePlainDocumentId(rs, primaryKeys, meta);

                                    if (!shouldMigrateRowWithCDC(database, tableName, docId)) continue;

                                    if (migrationStateTracker.isRowMigrated(database, tableName, docId)) {
                                        successfullyMigratedRows.incrementAndGet();
                                        continue;
                                    }

                                    JsonObject doc = createDynamicDocument(rs);
                                    doc = encryptionService.decryptDocument(doc, docId);

                                    docs.add(doc);
                                    docIds.add(docId);

                                    // ── PLACE 1: BULK INSERT BLOCK ────────────────────
                                    if (docs.size() >= BULK_INSERT_SIZE) {

                                        int inserted = bulkInsertDocuments(targetCollection, docs, docIds, tableName);

                                        for (int i = 0; i < docIds.size(); i++) {
                                            migrationStateTracker.markRowMigrated(database, tableName, docIds.get(i));
                                        }
                                        long migratedRows = successfullyMigratedRows.addAndGet(inserted);

                                        docs.clear();
                                        docIds.clear();

                                        long tableDocs  = tableDocumentsCreated.addAndGet(inserted);
                                        long globalDocs = globalDocumentsMigrated.addAndGet(inserted);
                                        long globalRows = totalRowsMigrated.addAndGet(inserted);

                                        // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
                                        long displayDocs      = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
                                        long displayTotal     = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : predictedDocuments;
                                        long displayTotalRows = (sameAsSourceTotalMysqlRows > 0) ? sameAsSourceTotalMysqlRows : totalRowsAcrossAllTables;
                                        
                                     // ✅ ADD THIS LINE
                                        if (displayDocs > displayTotal) displayTotal = displayDocs;

                                        finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
                                        if (migratedRows % 100 == 0) {
                                            checkpointService.updateCheckpoint(finalCheckpoint);
                                        }

                                        long now = System.currentTimeMillis();
                                        long timeSinceLastUpdate = now - lastSpeedUpdateTime.get();
                                        if (timeSinceLastUpdate >= 1000) {
                                            long docsDiff = globalDocs - lastSpeedDocCount.get();
                                            int  speed    = (int) ((docsDiff * 1000) / timeSinceLastUpdate);
                                            currentCalculatedSpeed.set(speed);
                                            lastSpeedUpdateTime.set(now);
                                            lastSpeedDocCount.set(globalDocs);
                                        }
                                        if (currentCalculatedSpeed.get() == 0) {
                                            long elapsed = now - tableStartTime;
                                            if (elapsed > 0) {
                                                currentCalculatedSpeed.set((int) ((globalDocs * 1000) / elapsed));
                                            }
                                        }

                                        if (!showCumulativeProgressOnly) {
                                            Map<String, Object> tableProgress = new HashMap<>();
                                            tableProgress.put("type",      "TABLE_PROGRESS");
                                            tableProgress.put("jobId",     jobId);
                                            tableProgress.put("table",     tableName);
                                            tableProgress.put("migrated",  tableDocs);
                                            tableProgress.put("total",     tableTotalDocuments);
                                            tableProgress.put("speed",     currentCalculatedSpeed.get());
                                            tableProgress.put("timestamp", Instant.now().toString());
                                            progressService.sendMessage(tableProgress);
                                        }

                                        progressService.sendOverallProgress(
                                                jobId,
                                                globalRows,
                                                displayTotalRows,   // ← FIXED (was totalRowsAcrossAllTables)
                                                displayDocs,
                                                displayTotal,
                                                currentCalculatedSpeed.get(),
                                                completedTables.get(),
                                                totalTablesToMigrate
                                        );

                                        logger.debug(" BATCH PROGRESS: Rows={}/{} | Docs={}/{} | Speed={} | Tables={}/{}",
                                                globalRows, displayTotalRows,
                                                displayDocs, displayTotal,
                                                currentCalculatedSpeed.get(),
                                                completedTables.get(), totalTablesToMigrate);
                                    }
                                }

                                // ── PLACE 2: FLUSH REMAINING DOCS ────────────────────
                                if (!docs.isEmpty()) {

                                    int inserted = bulkInsertDocuments(targetCollection, docs, docIds, tableName);

                                    for (int i = 0; i < docIds.size(); i++) {
                                        migrationStateTracker.markRowMigrated(database, tableName, docIds.get(i));
                                    }
                                    long migratedRows = successfullyMigratedRows.addAndGet(inserted);

                                    long tableDocs  = tableDocumentsCreated.addAndGet(inserted);
                                    long globalDocs = globalDocumentsMigrated.addAndGet(inserted);
                                    long globalRows = totalRowsMigrated.addAndGet(inserted);

                                    // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
                                    long displayDocs      = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
                                    long displayTotal     = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : predictedDocuments;
                                    long displayTotalRows = (sameAsSourceTotalMysqlRows > 0) ? sameAsSourceTotalMysqlRows : totalRowsAcrossAllTables; // ← ADDED
                                    
                                 // ✅ ADD THIS LINE
                                    if (displayDocs > displayTotal) displayTotal = displayDocs;

                                    finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
                                    checkpointService.updateCheckpoint(finalCheckpoint);

                                    long now          = System.currentTimeMillis();
                                    long totalElapsed = now - tableStartTime;
                                    int finalSpeed    = totalElapsed > 0
                                            ? (int) ((tableDocs * 1000) / totalElapsed)
                                            : currentCalculatedSpeed.get();
                                    if (finalSpeed > 0) currentCalculatedSpeed.set(finalSpeed);

                                    if (!showCumulativeProgressOnly) {
                                        Map<String, Object> tableProgress = new HashMap<>();
                                        tableProgress.put("type",      "TABLE_PROGRESS");
                                        tableProgress.put("jobId",     jobId);
                                        tableProgress.put("table",     tableName);
                                        tableProgress.put("migrated",  tableDocs);
                                        tableProgress.put("total",     tableTotalDocuments);
                                        tableProgress.put("speed",     currentCalculatedSpeed.get());
                                        tableProgress.put("timestamp", Instant.now().toString());
                                        progressService.sendMessage(tableProgress);
                                    }

                                    progressService.sendOverallProgress(
                                            jobId,
                                            globalRows,
                                            displayTotalRows,   // ← FIXED (was missing definition, now added above)
                                            displayDocs,
                                            displayTotal,
                                            currentCalculatedSpeed.get(),
                                            completedTables.get(),
                                            totalTablesToMigrate
                                    );
                                }
                            }

                        } catch (Exception e) {
                            logger.error(" Batch failed for table {} at offset {}: {}",
                                    tableName, currentOffset, e.getMessage());
                            hadFailure.set(true);
                        } finally {
                            closeConnection(conn);
                            semaphore.release();
                        }
                    });
                }

                executor.shutdown();
                executor.awaitTermination(12, TimeUnit.HOURS);

            } catch (Exception e) {
                logger.error(" Connection error during migration of table {}: {}", tableName, e.getMessage());
                hadFailure.set(true);
            }

            if (successfullyMigratedRows.get() >= tableTotalDocuments) {
                break;
            }

            if (shouldStop) {
                logger.info(" Stop requested, exiting retry loop for table {}", tableName);
                break;
            }

            if (hadFailure.get()) {
                logger.warn(" Table {} incomplete ({}/{}), retrying in 5 seconds ...",
                        tableName, successfullyMigratedRows.get(), tableTotalDocuments);
                Thread.sleep(5000);
            }
        }

        int recovered = retryPersistentlyFailedDocuments(targetCollection, tableName, jobId);
        if (recovered > 0) {
            logger.info(" Recovered {} additional documents for table: {}", recovered, tableName);
            long finalMigrated = successfullyMigratedRows.addAndGet(recovered);
            long finalDocs = tableDocumentsCreated.addAndGet(recovered);
            globalDocumentsMigrated.addAndGet(recovered);
            totalRowsMigrated.addAndGet(recovered);
            finalCheckpoint.updateProgress(finalMigrated, finalMigrated, finalDocs);
            checkpointService.updateCheckpoint(finalCheckpoint);
        }

        checkpointService.markCompleted(transferId);
        logger.info(" Checkpoint marked COMPLETED for table: {}", transferId);

        if (!showCumulativeProgressOnly) {
            long tableEndTime  = System.currentTimeMillis();
            long tableDuration = (tableEndTime - tableStartTime) / 1000;
            int  avgSpeed      = tableDuration > 0 ? (int) (tableDocumentsCreated.get() / tableDuration) : 0;

            Map<String, Object> completeMsg = new HashMap<>();
            completeMsg.put("type",             "TABLE_COMPLETE");
            completeMsg.put("jobId",            jobId);
            completeMsg.put("table",            tableName);
            completeMsg.put("documentsCreated", tableDocumentsCreated.get());
            completeMsg.put("durationSeconds",  tableDuration);
            completeMsg.put("avgSpeed",         avgSpeed);
            completeMsg.put("timestamp",        Instant.now().toString());
            progressService.sendMessage(completeMsg);

            logger.info(" Table {} completed: {} docs in {}s @ {} docs/sec",
                    tableName, tableDocumentsCreated.get(), tableDuration, avgSpeed);
        }

        return tableDocumentsCreated.get();
    }
    
    
    
    
    
    
    
    
    
    
    
    
    
    

   
    public Map<String, Object> migrateMultipleDatabases(
            List<String> databases,
            List<List<String>> tablesList,
            String bucket,
            String scope,
            String collection) throws Exception {

        long startTime = System.currentTimeMillis();

        String jobId = "CUM_MIG_" + System.currentTimeMillis() + "_" + UUID.randomUUID().toString().substring(0, 8);

        logger.info(" Starting CUMULATIVE migration job {}: {} databases", jobId, databases.size());

        MariadbConnectionRequestDTO mysqlConfig = mySQLConnectionService.getStoredConnectionConfig();

        if (mysqlConfig == null) {
            throw new RuntimeException("MySQL connection not established.");
        }

       
        Map<String, Long> databaseRowCounts = new HashMap<>();
        long cumulativeTotalRows = 0;
        long predictedDocuments = 0;
        int totalCdcPreMigrationSuccess = 0;
        int totalCdcPreMigrationFailed = 0;
        List<String> allCdcFailedTables = new ArrayList<>();
        int totalTablesCount = 0;

        for (int i = 0; i < databases.size(); i++) {
            String database = databases.get(i);
            initializeConnectionConfig(mysqlConfig, database);
            Connection conn = createConnection();
            try {
                long dbTotalRows = 0;
                List<String> tables = tablesList.get(i);
                totalTablesCount += tables.size();

                for (String table : tables) {
                    long rowCount = getTotalRowCount(conn, table);
                    dbTotalRows += rowCount;

                    try {
                        migrationStateTracker.startMigration(database, table, rowCount);
                        cdcService.startCDC(database, table, bucket, scope, collection);
                        totalCdcPreMigrationSuccess++;
                    } catch (Exception e) {
                        totalCdcPreMigrationFailed++;
                        allCdcFailedTables.add(database + "." + table);
                    }
                }
                databaseRowCounts.put(database, dbTotalRows);
                cumulativeTotalRows += dbTotalRows;
                predictedDocuments += dbTotalRows;
            } finally {
                closeConnection(conn);
            }
        }

       
        this.totalTablesToMigrate = totalTablesCount;

        progressService.sendCumulativeInitial(jobId, cumulativeTotalRows, databases.size(), predictedDocuments);

        this.currentJobId = jobId;
        this.isCumulativeMigration = true;
        this.cumulativeTotalRows = cumulativeTotalRows;
        this.totalDatabasesToMigrate = databases.size();
        this.cumulativeRowsMigrated = 0;
        this.lastCumulativeUpdateTime = System.currentTimeMillis();
        this.lastCumulativeMigrated = 0;

        Collection targetCollection = couchbaseConnectionService.getCluster()
                .bucket(bucket)
                .scope(scope)
                .collection(collection);

        Map<String, Object> result = new HashMap<>();
        Map<String, Object> databaseResults = new HashMap<>();
        long cumulativeMigrated = 0;
        long cumulativeDocumentsCreated = 0;

        try {
            for (int dbIndex = 0; dbIndex < databases.size(); dbIndex++) {
                String database = databases.get(dbIndex);
                List<String> tables = tablesList.get(dbIndex);
                long dbTotalRows = databaseRowCounts.get(database);

                currentMigratingDatabase = database;
                currentDatabaseIndex = dbIndex;
                progressService.sendDatabaseSwitch(jobId, database, dbTotalRows, dbIndex, databases.size());

                Map<String, Object> dbResult = migrateSingleDatabaseInCumulativeMode(
                        mysqlConfig,
                        database,
                        tables,
                        targetCollection,
                        jobId,
                        dbTotalRows
                );

                boolean success = (Boolean) dbResult.getOrDefault("success", false);
                if (success) {
                    long migratedRows = ((Number) dbResult.get("mysql_rows_processed")).longValue();
                    long documentsCreated = ((Number) dbResult.get("couchbase_documents_created")).longValue();

                    cumulativeMigrated += migratedRows;
                    cumulativeDocumentsCreated += documentsCreated;

                    try {
                        for (String table : tables) {
                            migrationStateTracker.completeMigration(database, table);
                        }
                    } catch (Exception e) {
                        logger.warn(" Failed to complete migration tracking: {}", e.getMessage());
                    }

                    long now = System.currentTimeMillis();
                    long timeDiff = now - lastCumulativeUpdateTime;
                    if (timeDiff > 0) {
                        long rowsDiff = cumulativeMigrated - lastCumulativeMigrated;
                        currentSpeed = (int) ((rowsDiff * 1000) / timeDiff);
                        lastCumulativeUpdateTime = now;
                        lastCumulativeMigrated = cumulativeMigrated;
                    }

                    cumulativeRowsMigrated = cumulativeMigrated;

                    progressService.updateCumulativeMigrated(jobId, cumulativeMigrated);
                    progressService.sendCumulativeProgress(jobId, migratedRows, cumulativeMigrated, currentSpeed, database);
                    progressService.markDatabaseCompleted(jobId, database, migratedRows);

                    databaseResults.put(database, dbResult);
                } else {
                    logger.error(" Failed to migrate database: {}", database);
                    progressService.sendError(jobId, "Failed to migrate database: " + database);
                }
            }

            long endTime = System.currentTimeMillis();
            long totalDuration = (endTime - startTime) / 1000;
            int averageSpeed = totalDuration > 0 ? (int) (cumulativeMigrated / totalDuration) : 0;

            progressService.sendCumulativeCompleted(jobId, totalDuration, averageSpeed, cumulativeMigrated, cumulativeTotalRows);
            progressService.sendCumulativeCompleted(jobId, cumulativeMigrated, averageSpeed);

            result.put("success", true);
            result.put("jobId", jobId);
            result.put("message", "Cumulative migration completed successfully");
            result.put("duration_seconds", totalDuration);
            result.put("total_databases", databases.size());
            result.put("cumulative_mysql_rows_processed", cumulativeMigrated);
            result.put("cumulative_couchbase_documents_created", cumulativeDocumentsCreated);
            result.put("average_speed_rows_per_sec", averageSpeed);
            result.put("databases_migrated", databases);
            result.put("database_results", databaseResults);
            result.put("cdc_started_before_migration", totalCdcPreMigrationSuccess > 0);
            result.put("cdc_pre_migration_success", totalCdcPreMigrationSuccess);
            result.put("cdc_pre_migration_failed", totalCdcPreMigrationFailed);

        } catch (Exception e) {
            progressService.sendError(jobId, "Cumulative migration failed: " + e.getMessage());
            throw e;
        } finally {
            isCumulativeMigration = false;
            cumulativeRowsMigrated = 0;
            cumulativeTotalRows = 0;
            currentDatabaseIndex = 0;
            totalDatabasesToMigrate = 0;
            currentMigratingDatabase = "";
            databaseRowCounts.clear();
            lastCumulativeUpdateTime = 0;
            lastCumulativeMigrated = 0;
        }

        return result;
    }

    private Map<String, Object> migrateSingleDatabaseInCumulativeMode(
            MariadbConnectionRequestDTO config,
            String database,
            List<String> tables,
            Collection targetCollection,
            String jobId,
            long dbTotalRows) throws Exception {

        logger.info(" Migrating database {} in cumulative mode: {} tables, {} rows",
                database, tables.size(), dbTotalRows);

        initializeConnectionConfig(config, database);

        Connection testConn = createConnection();
        Map<String, Object> result = new HashMap<>();

        try {
            Map<String, Long> allTableCounts = new HashMap<>();
            for (String table : tables) {
                long rowCount = getTotalRowCount(testConn, table);
                allTableCounts.put(table, rowCount);
            }

            long databaseRowsMigrated = 0;
            long databaseDocumentsCreated = 0;

            for (String table : tables) {
                try {
                    long tableRows = allTableCounts.get(table);
                    logger.info("  Migrating table {}: {} rows", table, tableRows);

                    long documentsCreated = migrateTableStandalone(
                            database,
                            table,
                            targetCollection,
                            jobId,
                            tableRows,
                            this.currentMigrationTotalRows,
                            this.currentMigrationPredictedDocs
                    );

                    databaseRowsMigrated += tableRows;
                    databaseDocumentsCreated += documentsCreated;
                    logger.info("  Table {} completed: {} rows → {} documents", table, tableRows, documentsCreated);
                } catch (Exception e) {
                    logger.error(" Error migrating table {}: {}", table, e.getMessage());
                    progressService.sendError(jobId, "Failed to migrate table " + table + " in database " + database);
                }
            }

            result.put("success", true);
            result.put("database", database);
            result.put("mysql_rows_processed", databaseRowsMigrated);
            result.put("couchbase_documents_created", databaseDocumentsCreated);
            result.put("tables_migrated", tables.size());
            result.put("tables_list", tables);

        } catch (Exception e) {
            logger.error(" Error migrating database {}: {}", database, e.getMessage(), e);
            result.put("success", false);
            result.put("error", e.getMessage());
            throw e;
        } finally {
            closeConnection(testConn);
        }

        return result;
    }

    private boolean shouldMigrateRowWithCDC(String database, String tableName, String rowId) {
        return true;
    }

    private Map<String, List<String>> classifyTables(
            List<String> tables,
            Map<String, Relationship> relationships) {

        Set<String> parentSet = new HashSet<>();
        Set<String> childSet = new HashSet<>();

        for (Relationship rel : relationships.values()) {
            parentSet.add(rel.getParentTable());
            childSet.add(rel.getChildTable());
        }

        Set<String> topLevelParents = new HashSet<>(parentSet);
        topLevelParents.removeAll(childSet);

        Set<String> chainTables = new HashSet<>(parentSet);
        chainTables.retainAll(childSet);

        List<String> parents = new ArrayList<>();
        List<String> children = new ArrayList<>();
        List<String> independent = new ArrayList<>();

        for (String table : tables) {
            if (chainTables.contains(table)) {
                children.add(table);
            } else if (topLevelParents.contains(table)) {
                parents.add(table);
            } else if (childSet.contains(table)) {
                children.add(table);
            } else {
                independent.add(table);
            }
        }

        Map<String, List<String>> classification = new HashMap<>();
        classification.put("independent", independent);
        classification.put("parents", parents);
        classification.put("children", children);

        return classification;
    }

    private Map<String, Object> predictDocumentCounts(
            Connection conn,
            List<String> independentTables,
            List<String> parentTables,
            List<String> childTables,
            Map<String, Relationship> allRelationships) throws SQLException {

        logger.info(" ========== DOCUMENT COUNT PREDICTION ========== ");

        Map<String, Object> prediction = new HashMap<>();
        long totalParentDocs = 0;
        long totalIndependentDocs = 0;
        long estimatedHistoryDocs = 0;
        long totalChildRowsEmbedded = 0;

        Map<String, Long> tableRowCounts = new HashMap<>();
        Map<String, Map<String, Object>> detailedBreakdown = new HashMap<>();

        
        for (String table : independentTables) {
            long rowCount = getTotalRowCount(conn, table);
            tableRowCounts.put(table, rowCount);
            totalIndependentDocs += rowCount;
        }

        
        for (String parentTable : parentTables) {
            long parentRowCount = getTotalRowCount(conn, parentTable);
            tableRowCounts.put(parentTable, parentRowCount);
            totalParentDocs += parentRowCount;

            List<Relationship> childRels = allRelationships.values().stream()
                    .filter(rel -> rel.getParentTable().equals(parentTable))
                    .collect(Collectors.toList());

            for (Relationship childRel : childRels) {
                String childTable = childRel.getChildTable();
                String childFK = childRel.getChildForeignKey();

                long childRowCount = getTotalRowCount(conn, childTable);
                tableRowCounts.put(childTable, childRowCount);
                totalChildRowsEmbedded += childRowCount;

                long parentsWithManyChildren = estimateParentsWithManyChildren(conn, childTable, childFK, MAX_EMBEDDED_ITEMS);
                estimatedHistoryDocs += parentsWithManyChildren;
            }
        }

        
        for (String childTable : childTables) {
            if (!tableRowCounts.containsKey(childTable)) {
                long childRowCount = getTotalRowCount(conn, childTable);
                tableRowCounts.put(childTable, childRowCount);
                totalChildRowsEmbedded += childRowCount;
            }
        }

        long totalCouchbaseDocuments = totalParentDocs + totalIndependentDocs + estimatedHistoryDocs;
        long totalMySQLRows = tableRowCounts.values().stream().mapToLong(Long::longValue).sum();

        prediction.put("total_mysql_rows", totalMySQLRows);
        prediction.put("total_couchbase_documents", totalCouchbaseDocuments);
        prediction.put("parent_documents", totalParentDocs);
        prediction.put("independent_documents", totalIndependentDocs);
        prediction.put("estimated_history_documents", estimatedHistoryDocs);
        prediction.put("total_child_rows_embedded", totalChildRowsEmbedded);

        logger.info("PREDICTION: {} MySQL rows → {} Couchbase docs", totalMySQLRows, totalCouchbaseDocuments);

        return prediction;
    }
    
    
    private int retryPersistentlyFailedDocuments(
            Collection targetCollection,
            String tableName,
            String jobId) {
        
        if (persistentlyFailedDocs.isEmpty()) {
            return 0;
        }
        
        logger.warn("🔄 Retrying {} persistently failed documents for table: {}", 
            persistentlyFailedDocs.size(), tableName);
        
        int recovered = 0;
        List<String> stillFailing = new ArrayList<>();
        
        for (Map.Entry<String, JsonObject> entry : persistentlyFailedDocs.entrySet()) {
            String docId = entry.getKey();
            JsonObject doc = entry.getValue();
            
            try {
                // Extended timeout and simple upsert
                targetCollection.upsert(
                    docId,
                    doc,
                    UpsertOptions.upsertOptions().timeout(Duration.ofSeconds(60))
                );
                
                recovered++;
                // ✅ Don't update counters here - let the calling method do it
                
                logger.info("✅ Recovered failed document: {}", docId);
                
            } catch (Exception e) {
                logger.error("❌ Still failing after final retry: {} - {}", docId, e.getMessage());
                stillFailing.add(docId);
            }
        }
        
        persistentlyFailedDocs.clear();
        
        logger.info("📊 Recovery complete for {}: {}/{} documents recovered", 
            tableName, recovered, recovered + stillFailing.size());
        
        if (!stillFailing.isEmpty()) {
            logger.error("⚠️ {} documents could not be recovered: {}", 
                stillFailing.size(), stillFailing);
        }
        
        return recovered;
    }
    
    
    
    
    
    
    
    
    private long estimateParentsWithManyChildren(
            Connection conn,
            String childTable,
            String foreignKey,
            int maxItems) throws SQLException {

        String query = "SELECT COUNT(*) FROM (" +
                " SELECT `" + foreignKey + "` " +
                " FROM `" + childTable + "` " +
                " GROUP BY `" + foreignKey + "` " +
                " HAVING COUNT(*) > ?" +
                ") AS parent_counts";

        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setInt(1, maxItems);
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getLong(1);
            }
        } catch (Exception e) {
            logger.debug("Could not estimate history docs for {}: {}", childTable, e.getMessage());
        }

        return 0;
    }

    private long migrateParentWithEmbeddedChildren(
            String database,
            String parentTable,
            Map<String, Relationship> allRelationships,
            Collection targetCollection,
            HybridMigrationStats stats,
            String jobId,
            long totalRows) throws Exception {

        logger.info("=== MIGRATING PARENT WITH EMBEDDED CHILDREN: {} ===", parentTable);

        List<Relationship> childRelationships = allRelationships.values().stream()
                .filter(rel -> rel.getParentTable().equals(parentTable))
                .collect(Collectors.toList());

        Connection conn = createConnection();
        long documentsCreated = 0;

        try {
            if (totalRows == 0) {
                return 0;
            }

            stats.setTotalParents((int) totalRows);

            List<String> primaryKeys = getPrimaryKeyColumns(conn, database, parentTable);
            List<String> tableColumns = getTableColumnsEnhanced(conn, parentTable);
            String dynamicQuery = buildDynamicSelectQuery(parentTable, tableColumns);

            documentsCreated = processParentBatchesWithEmbeddingFast(
                    database,
                    parentTable,
                    primaryKeys,
                    dynamicQuery,
                    childRelationships,
                    targetCollection,
                    totalRows,
                    stats,
                    allRelationships,
                    jobId
            );

        } finally {
            closeConnection(conn);
        }

        logger.info(" Completed {} with all children embedded RECURSIVELY", parentTable);
        return documentsCreated;
    }


   
   
   
   

    
//    private long processParentBatchesWithEmbeddingFast(
//            String database,
//            String parentTable,
//            List<String> parentPrimaryKeys,
//            String dynamicQuery,
//            List<Relationship> childRelationships,
//            Collection targetCollection,
//            long totalRows,
//            HybridMigrationStats stats,
//            Map<String, Relationship> allRelationships,
//            String jobId) throws Exception {
//
//        final long tableStartTime = System.currentTimeMillis();
//        final AtomicLong lastSpeedUpdateTime   = new AtomicLong(tableStartTime);
//        final AtomicLong lastSpeedDocCount     = new AtomicLong(0);
//        final AtomicInteger currentCalculatedSpeed = new AtomicInteger(0);
//
//        // ── CHECKPOINT ──────────────────────────────────────────────────────────
//        String transferId = jobId + "_" + parentTable;
//        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);
//
//        if (checkpoint == null) {
//            checkpoint = new MigrationCheckpointEntity(jobId, database, parentTable);
//            checkpoint.setTotalRows(totalRows);
//            checkpoint.setBatchSize(BATCH_SIZE);
//            checkpoint.setBucket(targetCollection.bucketName());
//            checkpoint.setScope(targetCollection.scopeName());
//            checkpoint.setCollection(targetCollection.name());
//            checkpointService.createCheckpoint(checkpoint);
//            logger.info(" Created new checkpoint for PARENT table: {}", transferId);
//        } else {
//            logger.info(" Loaded existing checkpoint for PARENT table: {} (rows migrated: {}/{})",
//                    transferId, checkpoint.getRowsMigrated(), checkpoint.getTotalRows());
//        }
//
//        // ── SHARED ATOMIC COUNTERS (survive across retry iterations) ─────────────
//        final AtomicLong successfullyMigratedRows = new AtomicLong(checkpoint.getRowsMigrated());
//        final AtomicLong documentsCreated         = new AtomicLong(checkpoint.getDocumentsMigrated());
//        final AtomicLong processed                = new AtomicLong(checkpoint.getRowsMigrated());
//
//        final MigrationCheckpointEntity finalCheckpoint = checkpoint;
//
//        // ── INITIAL TABLE_START WS MESSAGE ──────────────────────────────────────
//        if (!showCumulativeProgressOnly) {
//            Map<String, Object> startMsg = new HashMap<>();
//            startMsg.put("type",               "TABLE_START");
//            startMsg.put("jobId",              jobId);
//            startMsg.put("table",              parentTable);
//            startMsg.put("migrated",           checkpoint.getRowsMigrated());
//            startMsg.put("total",              totalRows);
//            startMsg.put("totalRows",          currentMigrationTotalRows);
//            startMsg.put("predictedDocuments", currentMigrationPredictedDocs);
//            startMsg.put("timestamp",          Instant.now().toString());
//            progressService.sendMessage(startMsg);
//        }
//
//        // ════════════════════════════════════════════════════════════════════════
//        // OUTER RETRY LOOP
//        // Keeps iterating until every parent row has been successfully migrated.
//        // On network failure: hadFailure=true → sleep 5s → retry from last
//        // confirmed offset (successfullyMigratedRows.get()).
//        // ════════════════════════════════════════════════════════════════════════
//        while (successfullyMigratedRows.get() < totalRows) {
//
//            long resumeOffset = successfullyMigratedRows.get();
//            logger.info(" [{}] (Re)starting parent migration from row {}/{} ...",
//                    parentTable, resumeOffset, totalRows);
//
//            AtomicBoolean hadFailure = new AtomicBoolean(false);
//
//            ExecutorService executor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
//            Semaphore semaphore      = new Semaphore(THREAD_POOL_SIZE);
//
//            // ── BATCH SUBMISSION LOOP ─────────────────────────────────────────
//            for (long offset = resumeOffset; offset < totalRows; offset += BATCH_SIZE) {
//
//                if (shouldStop) {
//                    logger.warn(" Migration stopped by user at row {}", successfullyMigratedRows.get());
//                    finalCheckpoint.setStatus("STOPPED");
//                    checkpointService.updateCheckpoint(finalCheckpoint);
//                    executor.shutdownNow();
//                    return documentsCreated.get();
//                }
//
//                semaphore.acquire();
//
//                final long currentOffset    = offset;
//                final long currentBatchSize = Math.min(BATCH_SIZE, totalRows - offset);
//
//                executor.submit(() -> {
//                    Connection conn = null;
//                    try {
//                        conn = createConnection();
//
//                        String query = dynamicQuery
//                                + " LIMIT "  + currentBatchSize
//                                + " OFFSET " + currentOffset;
//
//                        try (PreparedStatement stmt = conn.prepareStatement(
//                                query,
//                                ResultSet.TYPE_FORWARD_ONLY,
//                                ResultSet.CONCUR_READ_ONLY)) {
//
//                            stmt.setFetchSize(3000);
//                            ResultSet rs = stmt.executeQuery();
//                            ResultSetMetaData meta = rs.getMetaData();
//
//                            List<JsonObject> parents     = new ArrayList<>();
//                            List<String>     parentIds   = new ArrayList<>();
//                            List<JsonObject> historyDocs = new ArrayList<>();
//
//                            while (rs.next()) {
//
//                                JsonObject parentDoc = createDynamicDocument(rs);
//                                String docId         = generatePlainDocumentId(rs, parentPrimaryKeys, meta);
//
//                                // ── SKIP already-migrated rows (idempotency) ─────
//                                if (migrationStateTracker.isRowMigrated(database, parentTable, docId)) {
//                                    successfullyMigratedRows.incrementAndGet();
//                                    processed.incrementAndGet();
//                                    continue;
//                                }
//
//                                // ── EMBED CHILDREN ────────────────────────────────
//                                for (Relationship rel : childRelationships) {
//                                    JsonObject history = embedChildrenInParentDoc(
//                                            conn, parentDoc, rel, stats, allRelationships);
//                                    if (history != null) {
//                                        historyDocs.add(history);
//                                    }
//                                }
//
//                                parentDoc = encryptionService.decryptDocument(parentDoc, docId);
//
//                                parents.add(parentDoc);
//                                parentIds.add(docId);
//
//                                // ── BULK INSERT WHEN BATCH FULL ───────────────────
//                                if (parents.size() >= BULK_INSERT_SIZE) {
//
//                                    int inserted = bulkInsertDocuments(targetCollection, parents, parentIds, parentTable);
//
//                                    // ── MARK MIGRATED AFTER CONFIRMED INSERT ──────
//                                    for (int i = 0; i < parentIds.size(); i++) {
//                                        migrationStateTracker.markRowMigrated(database, parentTable, parentIds.get(i));
//                                    }
//                                    long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//                                    long currentDocs  = documentsCreated.addAndGet(inserted);
//                                    long globalDocs   = globalDocumentsMigrated.addAndGet(inserted);
//                                    long globalRows   = totalRowsMigrated.addAndGet(inserted);
//                                    processed.addAndGet(inserted);
//
//                                    parents.clear();
//                                    parentIds.clear();
//
//                                    // Persist checkpoint every 100 rows
//                                    finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                    if (migratedRows % 100 == 0) {
//                                        checkpointService.updateCheckpoint(finalCheckpoint);
//                                    }
//
//                                    // Speed calculation
//                                    long now = System.currentTimeMillis();
//                                    long timeSinceLastUpdate = now - lastSpeedUpdateTime.get();
//                                    if (timeSinceLastUpdate >= 1000) {
//                                        long docsDiff = globalDocs - lastSpeedDocCount.get();
//                                        int  speed    = (int) ((docsDiff * 1000) / timeSinceLastUpdate);
//                                        currentCalculatedSpeed.set(speed);
//                                        lastSpeedUpdateTime.set(now);
//                                        lastSpeedDocCount.set(globalDocs);
//                                    }
//                                    if (currentCalculatedSpeed.get() == 0) {
//                                        long elapsed = now - tableStartTime;
//                                        if (elapsed > 0) {
//                                            currentCalculatedSpeed.set((int) ((currentDocs * 1000) / elapsed));
//                                        }
//                                    }
//
//                                    // WebSocket progress
//                                    if (!showCumulativeProgressOnly) {
//                                        Map<String, Object> tableProgress = new HashMap<>();
//                                        tableProgress.put("type",      "TABLE_PROGRESS");
//                                        tableProgress.put("jobId",     jobId);
//                                        tableProgress.put("table",     parentTable);
//                                        tableProgress.put("migrated",  currentDocs);
//                                        tableProgress.put("total",     totalRows);
//                                        tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                        tableProgress.put("timestamp", Instant.now().toString());
//                                        progressService.sendMessage(tableProgress);
//                                    }
//
//                                    progressService.sendOverallProgress(
//                                            jobId,
//                                            globalRows,
//                                            currentMigrationTotalRows,
//                                            globalDocs,
//                                            currentMigrationPredictedDocs,
//                                            currentCalculatedSpeed.get(),
//                                            completedTables.get(),
//                                            totalTablesToMigrate
//                                    );
//
//                                    logger.debug(" PARENT BATCH PROGRESS: Rows={}/{} | Docs={}/{} | Speed={} | Tables={}/{}",
//                                            globalRows, currentMigrationTotalRows,
//                                            globalDocs, currentMigrationPredictedDocs,
//                                            currentCalculatedSpeed.get(),
//                                            completedTables.get(), totalTablesToMigrate);
//                                }
//                            }
//
//                            // ── FLUSH REMAINING PARENTS IN BATCH ─────────────────
//                            if (!parents.isEmpty()) {
//
//                                int inserted = bulkInsertDocuments(targetCollection, parents, parentIds, parentTable);
//
//                                // ── MARK MIGRATED AFTER CONFIRMED INSERT ──────────
//                                for (int i = 0; i < parentIds.size(); i++) {
//                                    migrationStateTracker.markRowMigrated(database, parentTable, parentIds.get(i));
//                                }
//                                long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//                                long currentDocs  = documentsCreated.addAndGet(inserted);
//                                long globalDocs   = globalDocumentsMigrated.addAndGet(inserted);
//                                long globalRows   = totalRowsMigrated.addAndGet(inserted);
//                                processed.addAndGet(inserted);
//
//                                // Persist checkpoint
//                                finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                checkpointService.updateCheckpoint(finalCheckpoint);
//
//                                long now         = System.currentTimeMillis();
//                                long totalElapsed = now - tableStartTime;
//                                int finalSpeed   = totalElapsed > 0
//                                        ? (int) ((currentDocs * 1000) / totalElapsed)
//                                        : currentCalculatedSpeed.get();
//                                if (finalSpeed > 0) currentCalculatedSpeed.set(finalSpeed);
//
//                                if (!showCumulativeProgressOnly) {
//                                    Map<String, Object> tableProgress = new HashMap<>();
//                                    tableProgress.put("type",      "TABLE_PROGRESS");
//                                    tableProgress.put("jobId",     jobId);
//                                    tableProgress.put("table",     parentTable);
//                                    tableProgress.put("migrated",  currentDocs);
//                                    tableProgress.put("total",     totalRows);
//                                    tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                    tableProgress.put("timestamp", Instant.now().toString());
//                                    progressService.sendMessage(tableProgress);
//                                }
//
//                                progressService.sendOverallProgress(
//                                        jobId,
//                                        globalRows,
//                                        currentMigrationTotalRows,
//                                        globalDocs,
//                                        currentMigrationPredictedDocs,
//                                        currentCalculatedSpeed.get(),
//                                        completedTables.get(),
//                                        totalTablesToMigrate
//                                );
//                            }
//
//                            // ── INSERT HISTORY OVERFLOW DOCS ──────────────────────
//                            if (!historyDocs.isEmpty()) {
//                                bulkInsertHistoryDocuments(targetCollection, historyDocs);
//                            }
//
//                        }
//
//                    } catch (Exception e) {
//                        logger.error(" Parent batch failed at offset {}: {}", currentOffset, e.getMessage());
//                        hadFailure.set(true);  // ← triggers outer loop retry
//                    } finally {
//                        closeConnection(conn);
//                        semaphore.release();
//                    }
//                });
//            }
//
//            executor.shutdown();
//            executor.awaitTermination(12, TimeUnit.HOURS);
//
//            // ── POST-ITERATION CHECK ───────────────────────────────────────────
//            if (successfullyMigratedRows.get() >= totalRows) {
//                break; // 100% done
//            }
//
//            if (shouldStop) {
//                logger.info(" Stop requested, exiting retry loop for table {}", parentTable);
//                break;
//            }
//
//            if (hadFailure.get()) {
//                logger.warn(" Parent table {} incomplete ({}/{}), retrying in 5 seconds ...",
//                        parentTable, successfullyMigratedRows.get(), totalRows);
//                Thread.sleep(5000);
//            }
//        }
//
//        // ── markCompleted ONLY called here — AFTER while-loop exits ─────────────
////        checkpointService.markCompleted(transferId);
////        logger.info(" Checkpoint marked COMPLETED for parent table: {}", transferId);
//        
//        
//     // ── RETRY PERSISTENTLY FAILED DOCS (FINAL ATTEMPT) ─────────────────────
//        int recovered = retryPersistentlyFailedDocuments(targetCollection, parentTable, jobId);
//        if (recovered > 0) {
//            logger.info("✅ Recovered {} additional parent documents for table: {}", recovered, parentTable);
//            
//            // Update counters (using correct variable names from parent method)
//            long finalMigrated = successfullyMigratedRows.addAndGet(recovered);
//            long finalDocs = documentsCreated.addAndGet(recovered);
//            globalDocumentsMigrated.addAndGet(recovered);
//            totalRowsMigrated.addAndGet(recovered);
//            
//            finalCheckpoint.updateProgress(finalMigrated, finalMigrated, finalDocs);
//            checkpointService.updateCheckpoint(finalCheckpoint);
//        }
//
//        // ── markCompleted ONLY called here — AFTER retry attempts ──────────────
//        checkpointService.markCompleted(transferId);
//        logger.info("✅ Checkpoint marked COMPLETED for parent table: {}", transferId);
//
//        // ── FINAL TABLE_COMPLETE WS MESSAGE ─────────────────────────────────────
//        if (!showCumulativeProgressOnly) {
//            long tableEndTime  = System.currentTimeMillis();
//            long tableDuration = (tableEndTime - tableStartTime) / 1000;
//            int  avgSpeed      = tableDuration > 0 ? (int) (documentsCreated.get() / tableDuration) : 0;
//
//            Map<String, Object> completeMsg = new HashMap<>();
//            completeMsg.put("type",             "TABLE_COMPLETE");
//            completeMsg.put("jobId",            jobId);
//            completeMsg.put("table",            parentTable);
//            completeMsg.put("documentsCreated", documentsCreated.get());
//            completeMsg.put("durationSeconds",  tableDuration);
//            completeMsg.put("avgSpeed",         avgSpeed);
//            completeMsg.put("timestamp",        Instant.now().toString());
//            progressService.sendMessage(completeMsg);
//        }
//
//        long totalTime = System.currentTimeMillis() - tableStartTime;
//        logger.info(" Processed {} parent docs (created {} documents) in {} ms",
//                processed.get(), documentsCreated.get(), totalTime);
//
//        return documentsCreated.get();
//    }
    
    
//    new
    
    
//    private long processParentBatchesWithEmbeddingFast(
//            String database,
//            String parentTable,
//            List<String> parentPrimaryKeys,
//            String dynamicQuery,
//            List<Relationship> childRelationships,
//            Collection targetCollection,
//            long totalRows,
//            HybridMigrationStats stats,
//            Map<String, Relationship> allRelationships,
//            String jobId) throws Exception {
//
//        final long tableStartTime = System.currentTimeMillis();
//        final AtomicLong lastSpeedUpdateTime      = new AtomicLong(tableStartTime);
//        final AtomicLong lastSpeedDocCount        = new AtomicLong(0);
//        final AtomicInteger currentCalculatedSpeed = new AtomicInteger(0);
//
//        String transferId = jobId + "_" + parentTable;
//        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);
//
//        if (checkpoint == null) {
//            checkpoint = new MigrationCheckpointEntity(jobId, database, parentTable);
//            checkpoint.setTotalRows(totalRows);
//            checkpoint.setBatchSize(BATCH_SIZE);
//            checkpoint.setBucket(targetCollection.bucketName());
//            checkpoint.setScope(targetCollection.scopeName());
//            checkpoint.setCollection(targetCollection.name());
//            checkpointService.createCheckpoint(checkpoint);
//            logger.info(" Created new checkpoint for PARENT table: {}", transferId);
//        } else {
//            logger.info(" Loaded existing checkpoint for PARENT table: {} (rows migrated: {}/{})",
//                    transferId, checkpoint.getRowsMigrated(), checkpoint.getTotalRows());
//        }
//
//        final AtomicLong successfullyMigratedRows = new AtomicLong(checkpoint.getRowsMigrated());
//        final AtomicLong documentsCreated         = new AtomicLong(checkpoint.getDocumentsMigrated());
//        final AtomicLong processed                = new AtomicLong(checkpoint.getRowsMigrated());
//        final MigrationCheckpointEntity finalCheckpoint = checkpoint;
//
//        if (!showCumulativeProgressOnly) {
//            Map<String, Object> startMsg = new HashMap<>();
//            startMsg.put("type",               "TABLE_START");
//            startMsg.put("jobId",              jobId);
//            startMsg.put("table",              parentTable);
//            startMsg.put("migrated",           checkpoint.getRowsMigrated());
//            startMsg.put("total",              totalRows);
//            startMsg.put("totalRows",          currentMigrationTotalRows);
//            startMsg.put("predictedDocuments", currentMigrationPredictedDocs);
//            startMsg.put("timestamp",          Instant.now().toString());
//            progressService.sendMessage(startMsg);
//        }
//
//        while (successfullyMigratedRows.get() < totalRows) {
//
//            long resumeOffset = successfullyMigratedRows.get();
//            logger.info(" [{}] (Re)starting parent migration from row {}/{} ...",
//                    parentTable, resumeOffset, totalRows);
//
//            AtomicBoolean hadFailure = new AtomicBoolean(false);
//            ExecutorService executor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
//            Semaphore semaphore      = new Semaphore(THREAD_POOL_SIZE);
//
//            for (long offset = resumeOffset; offset < totalRows; offset += BATCH_SIZE) {
//
//                if (shouldStop) {
//                    logger.warn(" Migration stopped by user at row {}", successfullyMigratedRows.get());
//                    finalCheckpoint.setStatus("STOPPED");
//                    checkpointService.updateCheckpoint(finalCheckpoint);
//                    executor.shutdownNow();
//                    return documentsCreated.get();
//                }
//
//                semaphore.acquire();
//
//                final long currentOffset    = offset;
//                final long currentBatchSize = Math.min(BATCH_SIZE, totalRows - offset);
//
//                executor.submit(() -> {
//                    Connection conn = null;
//                    try {
//                        conn = createConnection();
//
//                        String query = dynamicQuery
//                                + " LIMIT "  + currentBatchSize
//                                + " OFFSET " + currentOffset;
//
//                        try (PreparedStatement stmt = conn.prepareStatement(
//                                query,
//                                ResultSet.TYPE_FORWARD_ONLY,
//                                ResultSet.CONCUR_READ_ONLY)) {
//
//                            stmt.setFetchSize(3000);
//                            ResultSet rs = stmt.executeQuery();
//                            ResultSetMetaData meta = rs.getMetaData();
//
//                            List<JsonObject> parents     = new ArrayList<>();
//                            List<String>     parentIds   = new ArrayList<>();
//                            List<JsonObject> historyDocs = new ArrayList<>();
//
//                            while (rs.next()) {
//
//                                JsonObject parentDoc = createDynamicDocument(rs);
//                                String docId         = generatePlainDocumentId(rs, parentPrimaryKeys, meta);
//
//                                if (migrationStateTracker.isRowMigrated(database, parentTable, docId)) {
//                                    successfullyMigratedRows.incrementAndGet();
//                                    processed.incrementAndGet();
//                                    continue;
//                                }
//
//                                for (Relationship rel : childRelationships) {
//                                    JsonObject history = embedChildrenInParentDoc(
//                                            conn, parentDoc, rel, stats, allRelationships);
//                                    if (history != null) {
//                                        historyDocs.add(history);
//                                    }
//                                }
//
//                                parentDoc = encryptionService.decryptDocument(parentDoc, docId);
//
//                                parents.add(parentDoc);
//                                parentIds.add(docId);
//
//                                if (parents.size() >= BULK_INSERT_SIZE) {
//
//                                    int inserted = bulkInsertDocuments(targetCollection, parents, parentIds, parentTable);
//
//                                    for (int i = 0; i < parentIds.size(); i++) {
//                                        migrationStateTracker.markRowMigrated(database, parentTable, parentIds.get(i));
//                                    }
//                                    long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//                                    long currentDocs  = documentsCreated.addAndGet(inserted);
//                                    long globalDocs   = globalDocumentsMigrated.addAndGet(inserted);
//                                    long globalRows   = totalRowsMigrated.addAndGet(inserted);
//                                    processed.addAndGet(inserted);
//
//                                    parents.clear();
//                                    parentIds.clear();
//
//                                    // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
//                                    long displayDocs  = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
//                                    long displayTotal = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : currentMigrationPredictedDocs;
//
//                                    finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                    
//                                    
//                                    if (migratedRows % 100 == 0) {
//                                        checkpointService.updateCheckpoint(finalCheckpoint);
//                                    }
//
//                                    long now = System.currentTimeMillis();
//                                    long timeSinceLastUpdate = now - lastSpeedUpdateTime.get();
//                                    if (timeSinceLastUpdate >= 1000) {
//                                        long docsDiff = globalDocs - lastSpeedDocCount.get();
//                                        int  speed    = (int) ((docsDiff * 1000) / timeSinceLastUpdate);
//                                        currentCalculatedSpeed.set(speed);
//                                        lastSpeedUpdateTime.set(now);
//                                        lastSpeedDocCount.set(globalDocs);
//                                    }
//                                    if (currentCalculatedSpeed.get() == 0) {
//                                        long elapsed = now - tableStartTime;
//                                        if (elapsed > 0) {
//                                            currentCalculatedSpeed.set((int) ((currentDocs * 1000) / elapsed));
//                                        }
//                                    }
//
//                                    if (!showCumulativeProgressOnly) {
//                                        Map<String, Object> tableProgress = new HashMap<>();
//                                        tableProgress.put("type",      "TABLE_PROGRESS");
//                                        tableProgress.put("jobId",     jobId);
//                                        tableProgress.put("table",     parentTable);
//                                        tableProgress.put("migrated",  currentDocs);
//                                        tableProgress.put("total",     totalRows);
//                                        tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                        tableProgress.put("timestamp", Instant.now().toString());
//                                        progressService.sendMessage(tableProgress);
//                                    }
//
//                                    progressService.sendOverallProgress(
//                                            jobId,
//                                            globalRows,
//                                            currentMigrationTotalRows,
//                                            displayDocs,   // ← GLOBAL COUNTER
//                                            displayTotal,  // ← GLOBAL TOTAL
//                                            currentCalculatedSpeed.get(),
//                                            completedTables.get(),
//                                            totalTablesToMigrate
//                                    );
//
//                                    logger.debug(" PARENT BATCH PROGRESS: Rows={}/{} | Docs={}/{} | Speed={} | Tables={}/{}",
//                                            globalRows, currentMigrationTotalRows,
//                                            displayDocs, displayTotal,
//                                            currentCalculatedSpeed.get(),
//                                            completedTables.get(), totalTablesToMigrate);
//                                }
//                            }
//
//                            // ── FLUSH REMAINING PARENTS ───────────────────────────
//                            if (!parents.isEmpty()) {
//
//                                int inserted = bulkInsertDocuments(targetCollection, parents, parentIds, parentTable);
//
//                                for (int i = 0; i < parentIds.size(); i++) {
//                                    migrationStateTracker.markRowMigrated(database, parentTable, parentIds.get(i));
//                                }
//                                long migratedRows = successfullyMigratedRows.addAndGet(inserted);
//                                long currentDocs  = documentsCreated.addAndGet(inserted);
//                                long globalDocs   = globalDocumentsMigrated.addAndGet(inserted);
//                                long globalRows   = totalRowsMigrated.addAndGet(inserted);
//                                processed.addAndGet(inserted);
//
//                                // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
////                                long displayDocs  = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
////                                long displayTotal = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : currentMigrationPredictedDocs;
//                                
//                             // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
//                                long displayDocs      = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
//                                long displayTotal     = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : currentMigrationPredictedDocs;
//                                long displayTotalRows = (sameAsSourceTotalMysqlRows > 0) ? sameAsSourceTotalMysqlRows : currentMigrationTotalRows;
//
//                                finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
//                                checkpointService.updateCheckpoint(finalCheckpoint);
//
//                                long now          = System.currentTimeMillis();
//                                long totalElapsed = now - tableStartTime;
//                                int finalSpeed    = totalElapsed > 0
//                                        ? (int) ((currentDocs * 1000) / totalElapsed)
//                                        : currentCalculatedSpeed.get();
//                                if (finalSpeed > 0) currentCalculatedSpeed.set(finalSpeed);
//
//                                if (!showCumulativeProgressOnly) {
//                                    Map<String, Object> tableProgress = new HashMap<>();
//                                    tableProgress.put("type",      "TABLE_PROGRESS");
//                                    tableProgress.put("jobId",     jobId);
//                                    tableProgress.put("table",     parentTable);
//                                    tableProgress.put("migrated",  currentDocs);
//                                    tableProgress.put("total",     totalRows);
//                                    tableProgress.put("speed",     currentCalculatedSpeed.get());
//                                    tableProgress.put("timestamp", Instant.now().toString());
//                                    progressService.sendMessage(tableProgress);
//                                }
//
////                                progressService.sendOverallProgress(
////                                        jobId,
////                                        globalRows,
////                                        currentMigrationTotalRows,
////                                        displayDocs,   // ← GLOBAL COUNTER
////                                        displayTotal,  // ← GLOBAL TOTAL
////                                        currentCalculatedSpeed.get(),
////                                        completedTables.get(),
////                                        totalTablesToMigrate
////                                );
//                                
//                                
//                                progressService.sendOverallProgress(
//                                	    jobId,
//                                	    globalRows,
//                                	    displayTotalRows,
//                                	    displayDocs,
//                                	    displayTotal,
//                                	    currentCalculatedSpeed.get(),
//                                	    completedTables.get(),
//                                	    totalTablesToMigrate
//                                	);
//                            }
//
//                            if (!historyDocs.isEmpty()) {
//                                bulkInsertHistoryDocuments(targetCollection, historyDocs);
//                            }
//                        }
//
//                    } catch (Exception e) {
//                        logger.error(" Parent batch failed at offset {}: {}", currentOffset, e.getMessage());
//                        hadFailure.set(true);
//                    } finally {
//                        closeConnection(conn);
//                        semaphore.release();
//                    }
//                });
//            }
//
//            executor.shutdown();
//            executor.awaitTermination(12, TimeUnit.HOURS);
//
//            if (successfullyMigratedRows.get() >= totalRows) {
//                break;
//            }
//
//            if (shouldStop) {
//                logger.info(" Stop requested, exiting retry loop for table {}", parentTable);
//                break;
//            }
//
//            if (hadFailure.get()) {
//                logger.warn(" Parent table {} incomplete ({}/{}), retrying in 5 seconds ...",
//                        parentTable, successfullyMigratedRows.get(), totalRows);
//                Thread.sleep(5000);
//            }
//        }
//
//        int recovered = retryPersistentlyFailedDocuments(targetCollection, parentTable, jobId);
//        if (recovered > 0) {
//            logger.info(" Recovered {} additional parent documents for table: {}", recovered, parentTable);
//            long finalMigrated = successfullyMigratedRows.addAndGet(recovered);
//            long finalDocs = documentsCreated.addAndGet(recovered);
//            globalDocumentsMigrated.addAndGet(recovered);
//            totalRowsMigrated.addAndGet(recovered);
//            finalCheckpoint.updateProgress(finalMigrated, finalMigrated, finalDocs);
//            checkpointService.updateCheckpoint(finalCheckpoint);
//        }
//
//        checkpointService.markCompleted(transferId);
//        logger.info(" Checkpoint marked COMPLETED for parent table: {}", transferId);
//
//        if (!showCumulativeProgressOnly) {
//            long tableEndTime  = System.currentTimeMillis();
//            long tableDuration = (tableEndTime - tableStartTime) / 1000;
//            int  avgSpeed      = tableDuration > 0 ? (int) (documentsCreated.get() / tableDuration) : 0;
//
//            Map<String, Object> completeMsg = new HashMap<>();
//            completeMsg.put("type",             "TABLE_COMPLETE");
//            completeMsg.put("jobId",            jobId);
//            completeMsg.put("table",            parentTable);
//            completeMsg.put("documentsCreated", documentsCreated.get());
//            completeMsg.put("durationSeconds",  tableDuration);
//            completeMsg.put("avgSpeed",         avgSpeed);
//            completeMsg.put("timestamp",        Instant.now().toString());
//            progressService.sendMessage(completeMsg);
//        }
//
//        long totalTime = System.currentTimeMillis() - tableStartTime;
//        logger.info(" Processed {} parent docs (created {} documents) in {} ms",
//                processed.get(), documentsCreated.get(), totalTime);
//
//        return documentsCreated.get();
//    }
//    
//    
    
    
    
    
    
    
    
    private long processParentBatchesWithEmbeddingFast(
            String database,
            String parentTable,
            List<String> parentPrimaryKeys,
            String dynamicQuery,
            List<Relationship> childRelationships,
            Collection targetCollection,
            long totalRows,
            HybridMigrationStats stats,
            Map<String, Relationship> allRelationships,
            String jobId) throws Exception {

        final long tableStartTime = System.currentTimeMillis();
        final AtomicLong lastSpeedUpdateTime      = new AtomicLong(tableStartTime);
        final AtomicLong lastSpeedDocCount        = new AtomicLong(0);
        final AtomicInteger currentCalculatedSpeed = new AtomicInteger(0);

        String transferId = jobId + "_" + parentTable;
        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);

        if (checkpoint == null) {
            checkpoint = new MigrationCheckpointEntity(jobId, database, parentTable);
            checkpoint.setTotalRows(totalRows);
            checkpoint.setBatchSize(BATCH_SIZE);
            checkpoint.setBucket(targetCollection.bucketName());
            checkpoint.setScope(targetCollection.scopeName());
            checkpoint.setCollection(targetCollection.name());
            checkpointService.createCheckpoint(checkpoint);
            logger.info(" Created new checkpoint for PARENT table: {}", transferId);
        } else {
            logger.info(" Loaded existing checkpoint for PARENT table: {} (rows migrated: {}/{})",
                    transferId, checkpoint.getRowsMigrated(), checkpoint.getTotalRows());
        }

        final AtomicLong successfullyMigratedRows = new AtomicLong(checkpoint.getRowsMigrated());
        final AtomicLong documentsCreated         = new AtomicLong(checkpoint.getDocumentsMigrated());
        final AtomicLong processed                = new AtomicLong(checkpoint.getRowsMigrated());
        final MigrationCheckpointEntity finalCheckpoint = checkpoint;

        if (!showCumulativeProgressOnly) {
            Map<String, Object> startMsg = new HashMap<>();
            startMsg.put("type",               "TABLE_START");
            startMsg.put("jobId",              jobId);
            startMsg.put("table",              parentTable);
            startMsg.put("migrated",           checkpoint.getRowsMigrated());
            startMsg.put("total",              totalRows);
            startMsg.put("totalRows",          currentMigrationTotalRows);
            startMsg.put("predictedDocuments", currentMigrationPredictedDocs);
            startMsg.put("timestamp",          Instant.now().toString());
            progressService.sendMessage(startMsg);
        }

        while (successfullyMigratedRows.get() < totalRows) {

            long resumeOffset = successfullyMigratedRows.get();
            logger.info(" [{}] (Re)starting parent migration from row {}/{} ...",
                    parentTable, resumeOffset, totalRows);

            AtomicBoolean hadFailure = new AtomicBoolean(false);
            ExecutorService executor = Executors.newFixedThreadPool(THREAD_POOL_SIZE);
            Semaphore semaphore      = new Semaphore(THREAD_POOL_SIZE);

            for (long offset = resumeOffset; offset < totalRows; offset += BATCH_SIZE) {

                if (shouldStop) {
                    logger.warn(" Migration stopped by user at row {}", successfullyMigratedRows.get());
                    finalCheckpoint.setStatus("STOPPED");
                    checkpointService.updateCheckpoint(finalCheckpoint);
                    executor.shutdownNow();
                    return documentsCreated.get();
                }

                semaphore.acquire();

                final long currentOffset    = offset;
                final long currentBatchSize = Math.min(BATCH_SIZE, totalRows - offset);

                executor.submit(() -> {
                    Connection conn = null;
                    try {
                        conn = createConnection();

                        String query = dynamicQuery
                                + " LIMIT "  + currentBatchSize
                                + " OFFSET " + currentOffset;

                        try (PreparedStatement stmt = conn.prepareStatement(
                                query,
                                ResultSet.TYPE_FORWARD_ONLY,
                                ResultSet.CONCUR_READ_ONLY)) {

                            stmt.setFetchSize(3000);
                            ResultSet rs = stmt.executeQuery();
                            ResultSetMetaData meta = rs.getMetaData();

                            List<JsonObject> parents     = new ArrayList<>();
                            List<String>     parentIds   = new ArrayList<>();
                            List<JsonObject> historyDocs = new ArrayList<>();

                            while (rs.next()) {

                                JsonObject parentDoc = createDynamicDocument(rs);
                                String docId         = generatePlainDocumentId(rs, parentPrimaryKeys, meta);

                                if (migrationStateTracker.isRowMigrated(database, parentTable, docId)) {
                                    successfullyMigratedRows.incrementAndGet();
                                    processed.incrementAndGet();
                                    continue;
                                }

                                for (Relationship rel : childRelationships) {
                                    JsonObject history = embedChildrenInParentDoc(
                                            conn, parentDoc, rel, stats, allRelationships);
                                    if (history != null) {
                                        historyDocs.add(history);
                                    }
                                }

                                parentDoc = encryptionService.decryptDocument(parentDoc, docId);

                                parents.add(parentDoc);
                                parentIds.add(docId);

                                // ── PLACE 1: BULK INSERT BLOCK ────────────────────
                                if (parents.size() >= BULK_INSERT_SIZE) {

                                    int inserted = bulkInsertDocuments(targetCollection, parents, parentIds, parentTable);

                                    for (int i = 0; i < parentIds.size(); i++) {
                                        migrationStateTracker.markRowMigrated(database, parentTable, parentIds.get(i));
                                    }
                                    long migratedRows = successfullyMigratedRows.addAndGet(inserted);
                                    long currentDocs  = documentsCreated.addAndGet(inserted);
                                    long globalDocs   = globalDocumentsMigrated.addAndGet(inserted);
                                    long globalRows   = totalRowsMigrated.addAndGet(inserted);
                                    processed.addAndGet(inserted);

                                    parents.clear();
                                    parentIds.clear();

                                    // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
                                    long displayDocs      = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
                                    long displayTotal     = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : currentMigrationPredictedDocs;
                                    long displayTotalRows = (sameAsSourceTotalMysqlRows > 0) ? sameAsSourceTotalMysqlRows : currentMigrationTotalRows; // ← ADDED
                                    
                                 // ✅ ADD THIS LINE
                                    if (displayDocs > displayTotal) displayTotal = displayDocs;

                                    finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);

                                    if (migratedRows % 100 == 0) {
                                        checkpointService.updateCheckpoint(finalCheckpoint);
                                    }

                                    long now = System.currentTimeMillis();
                                    long timeSinceLastUpdate = now - lastSpeedUpdateTime.get();
                                    if (timeSinceLastUpdate >= 1000) {
                                        long docsDiff = globalDocs - lastSpeedDocCount.get();
                                        int  speed    = (int) ((docsDiff * 1000) / timeSinceLastUpdate);
                                        currentCalculatedSpeed.set(speed);
                                        lastSpeedUpdateTime.set(now);
                                        lastSpeedDocCount.set(globalDocs);
                                    }
                                    if (currentCalculatedSpeed.get() == 0) {
                                        long elapsed = now - tableStartTime;
                                        if (elapsed > 0) {
                                            currentCalculatedSpeed.set((int) ((currentDocs * 1000) / elapsed));
                                        }
                                    }

                                    if (!showCumulativeProgressOnly) {
                                        Map<String, Object> tableProgress = new HashMap<>();
                                        tableProgress.put("type",      "TABLE_PROGRESS");
                                        tableProgress.put("jobId",     jobId);
                                        tableProgress.put("table",     parentTable);
                                        tableProgress.put("migrated",  currentDocs);
                                        tableProgress.put("total",     totalRows);
                                        tableProgress.put("speed",     currentCalculatedSpeed.get());
                                        tableProgress.put("timestamp", Instant.now().toString());
                                        progressService.sendMessage(tableProgress);
                                    }

                                    progressService.sendOverallProgress(
                                            jobId,
                                            globalRows,
                                            displayTotalRows,   // ← FIXED (was currentMigrationTotalRows)
                                            displayDocs,
                                            displayTotal,
                                            currentCalculatedSpeed.get(),
                                            completedTables.get(),
                                            totalTablesToMigrate
                                    );

                                    logger.debug(" PARENT BATCH PROGRESS: Rows={}/{} | Docs={}/{} | Speed={} | Tables={}/{}",
                                            globalRows, displayTotalRows,
                                            displayDocs, displayTotal,
                                            currentCalculatedSpeed.get(),
                                            completedTables.get(), totalTablesToMigrate);
                                }
                            }

                            // ── PLACE 2: FLUSH REMAINING PARENTS ─────────────────
                            if (!parents.isEmpty()) {

                                int inserted = bulkInsertDocuments(targetCollection, parents, parentIds, parentTable);

                                for (int i = 0; i < parentIds.size(); i++) {
                                    migrationStateTracker.markRowMigrated(database, parentTable, parentIds.get(i));
                                }
                                long migratedRows = successfullyMigratedRows.addAndGet(inserted);
                                long currentDocs  = documentsCreated.addAndGet(inserted);
                                long globalDocs   = globalDocumentsMigrated.addAndGet(inserted);
                                long globalRows   = totalRowsMigrated.addAndGet(inserted);
                                processed.addAndGet(inserted);

                                // ── GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──
                                long displayDocs      = (sameAsSourceTotalDocs > 0) ? sameAsSourceBatchCounter.addAndGet(inserted) : globalDocs;
                                long displayTotal     = (sameAsSourceTotalDocs > 0) ? sameAsSourceTotalDocs : currentMigrationPredictedDocs;
                                long displayTotalRows = (sameAsSourceTotalMysqlRows > 0) ? sameAsSourceTotalMysqlRows : currentMigrationTotalRows;
                                
                                
                             // ✅ ADD THIS LINE
                                if (displayDocs > displayTotal) displayTotal = displayDocs;

                                finalCheckpoint.updateProgress(migratedRows, migratedRows, globalDocs);
                                checkpointService.updateCheckpoint(finalCheckpoint);

                                long now          = System.currentTimeMillis();
                                long totalElapsed = now - tableStartTime;
                                int finalSpeed    = totalElapsed > 0
                                        ? (int) ((currentDocs * 1000) / totalElapsed)
                                        : currentCalculatedSpeed.get();
                                if (finalSpeed > 0) currentCalculatedSpeed.set(finalSpeed);

                                if (!showCumulativeProgressOnly) {
                                    Map<String, Object> tableProgress = new HashMap<>();
                                    tableProgress.put("type",      "TABLE_PROGRESS");
                                    tableProgress.put("jobId",     jobId);
                                    tableProgress.put("table",     parentTable);
                                    tableProgress.put("migrated",  currentDocs);
                                    tableProgress.put("total",     totalRows);
                                    tableProgress.put("speed",     currentCalculatedSpeed.get());
                                    tableProgress.put("timestamp", Instant.now().toString());
                                    progressService.sendMessage(tableProgress);
                                }

                                progressService.sendOverallProgress(
                                        jobId,
                                        globalRows,
                                        displayTotalRows,
                                        displayDocs,
                                        displayTotal,
                                        currentCalculatedSpeed.get(),
                                        completedTables.get(),
                                        totalTablesToMigrate
                                );
                            }

                            if (!historyDocs.isEmpty()) {
                                bulkInsertHistoryDocuments(targetCollection, historyDocs);
                            }
                        }

                    } catch (Exception e) {
                        logger.error(" Parent batch failed at offset {}: {}", currentOffset, e.getMessage());
                        hadFailure.set(true);
                    } finally {
                        closeConnection(conn);
                        semaphore.release();
                    }
                });
            }

            executor.shutdown();
            executor.awaitTermination(12, TimeUnit.HOURS);

            if (successfullyMigratedRows.get() >= totalRows) {
                break;
            }

            if (shouldStop) {
                logger.info(" Stop requested, exiting retry loop for table {}", parentTable);
                break;
            }

            if (hadFailure.get()) {
                logger.warn(" Parent table {} incomplete ({}/{}), retrying in 5 seconds ...",
                        parentTable, successfullyMigratedRows.get(), totalRows);
                Thread.sleep(5000);
            }
        }

        int recovered = retryPersistentlyFailedDocuments(targetCollection, parentTable, jobId);
        if (recovered > 0) {
            logger.info(" Recovered {} additional parent documents for table: {}", recovered, parentTable);
            long finalMigrated = successfullyMigratedRows.addAndGet(recovered);
            long finalDocs = documentsCreated.addAndGet(recovered);
            globalDocumentsMigrated.addAndGet(recovered);
            totalRowsMigrated.addAndGet(recovered);
            finalCheckpoint.updateProgress(finalMigrated, finalMigrated, finalDocs);
            checkpointService.updateCheckpoint(finalCheckpoint);
        }

        checkpointService.markCompleted(transferId);
        logger.info(" Checkpoint marked COMPLETED for parent table: {}", transferId);

        if (!showCumulativeProgressOnly) {
            long tableEndTime  = System.currentTimeMillis();
            long tableDuration = (tableEndTime - tableStartTime) / 1000;
            int  avgSpeed      = tableDuration > 0 ? (int) (documentsCreated.get() / tableDuration) : 0;

            Map<String, Object> completeMsg = new HashMap<>();
            completeMsg.put("type",             "TABLE_COMPLETE");
            completeMsg.put("jobId",            jobId);
            completeMsg.put("table",            parentTable);
            completeMsg.put("documentsCreated", documentsCreated.get());
            completeMsg.put("durationSeconds",  tableDuration);
            completeMsg.put("avgSpeed",         avgSpeed);
            completeMsg.put("timestamp",        Instant.now().toString());
            progressService.sendMessage(completeMsg);
        }

        long totalTime = System.currentTimeMillis() - tableStartTime;
        logger.info(" Processed {} parent docs (created {} documents) in {} ms",
                processed.get(), documentsCreated.get(), totalTime);

        return documentsCreated.get();
    }
    
    
    
    
    
    
    
    
    
    
    
    
    
    
    

    private JsonObject embedChildrenInParentDoc(
            Connection conn,
            JsonObject parentDoc,
            Relationship relationship,
            HybridMigrationStats stats,
            Map<String, Relationship> allRelationships) throws SQLException {

        String childTable = relationship.getChildTable();
        String parentPK = relationship.getParentPrimaryKey();
        String childFK = relationship.getChildForeignKey();

        Object parentId = parentDoc.get(parentPK);
        if (parentId == null) {
            return null;
        }

        String query = "SELECT * FROM `" + childTable + "` WHERE `" + childFK + "` = ?";
        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setObject(1, parentId);

            ResultSet rs = stmt.executeQuery();
            List<JsonObject> children = new ArrayList<>();

            while (rs.next()) {
                JsonObject childDoc = createDynamicDocument(rs);

                List<Relationship> grandchildRels = allRelationships.values().stream()
                        .filter(rel -> rel.getParentTable().equals(childTable))
                        .collect(Collectors.toList());

                for (Relationship grandchildRel : grandchildRels) {
                    embedChildrenInParentDoc(conn, childDoc, grandchildRel, stats, allRelationships);
                }

                Object fkValue = childDoc.get(childFK);
                String childDocId = String.valueOf(fkValue) + "_" +
                        (childDoc.containsKey("id")
                                ? String.valueOf(childDoc.get("id"))
                                : UUID.randomUUID().toString());

                childDoc = encryptionService.decryptDocument(childDoc, childDocId);

                children.add(childDoc);
            }

            int childCount = children.size();
            if (childCount == 0) {
                return null;
            }

            stats.incrementTotalChildItems(childCount);

            if (childCount == 1) {
                parentDoc.put(childTable, children.get(0));
                stats.incrementParentsWithEmbeddedOnly();
                stats.incrementEmbeddedItems(1);
                return null;
            }

            if (childCount <= MAX_EMBEDDED_ITEMS) {
                parentDoc.put(childTable, JsonArray.from(children));
                stats.incrementParentsWithEmbeddedOnly();
                stats.incrementEmbeddedItems(childCount);
                return null;
            }

            List<JsonObject> recent = children.subList(0, RECENT_ITEMS_LIMIT);
            List<JsonObject> historical = children.subList(RECENT_ITEMS_LIMIT, childCount);

            parentDoc.put(childTable, JsonArray.from(recent));

            JsonObject historyDoc = JsonObject.create();
            historyDoc.put("type", "history");
            historyDoc.put("parent_id", String.valueOf(parentId));
            historyDoc.put("child_table", childTable);
            historyDoc.put("historical_items", JsonArray.from(historical));
            historyDoc.put("item_count", historical.size());

            stats.incrementParentsWithHybrid();
            stats.incrementHistoryDocumentsCreated();
            stats.incrementEmbeddedItems(recent.size());
            stats.incrementHistoricalItems(historical.size());

            String historyKey = "history::" + parentId + "::" + childTable;
            return encryptionService.encryptDocument(historyDoc, historyKey);
        }
    }


    
    
    private int bulkInsertDocuments(
            Collection collection,
            List<JsonObject> documents,
            List<String> documentIds,
            String tableName) {

        int successCount = 0;
        List<String> failedDocIds = new ArrayList<>();

        for (int i = 0; i < documents.size(); i++) {

            String docId = documentIds.get(i);
            JsonObject doc = documents.get(i);

            try {
                long migrationTimestamp = System.currentTimeMillis();

                try {
                    GetResult existing = collection.get(docId);
                    JsonObject existingDoc = existing.contentAsObject();

                    Long existingTs = existingDoc.getLong("_mysqlTimestamp");
                    if (existingTs == null) existingTs = existingDoc.getLong("_lastModified");
                    if (existingTs == null) existingTs = existingDoc.getLong("_migration_timestamp");

                    if (existingTs != null && existingTs >= migrationTimestamp) {
                        successCount++;
                        continue;
                    }

                    replaceWithRetry(collection, docId, doc);
                    successCount++;

                } catch (DocumentNotFoundException e) {

                    try {
                        insertWithRetry(collection, docId, doc);
                        successCount++;

                    } catch (DocumentExistsException dee) {

                        GetResult newlyInserted = collection.get(docId);
                        JsonObject newDoc = newlyInserted.contentAsObject();

                        Long newTs = newDoc.getLong("_mysqlTimestamp");
                        if (newTs == null) newTs = newDoc.getLong("_lastModified");
                        if (newTs == null) newTs = newDoc.getLong("_migration_timestamp");

                        if (newTs == null || newTs < migrationTimestamp) {
                            replaceWithRetry(collection, docId, doc);
                        }

                        successCount++;
                    }
                }

            } catch (Exception ex) {
                // ⚠️ FIXED: Don't increment successCount for failures
                logger.error("❌ Failed document {}: {}", docId, ex.getMessage());
                failedDocIds.add(docId);
            }
        }

        // ✅ RETRY FAILED DOCUMENTS
        if (!failedDocIds.isEmpty()) {
            logger.warn("🔄 Retrying {} failed documents from batch", failedDocIds.size());
            
            for (String docId : failedDocIds) {
                int docIndex = documentIds.indexOf(docId);
                JsonObject doc = documents.get(docIndex);
                
                try {
                    collection.upsert(
                        docId, 
                        doc,
                        UpsertOptions.upsertOptions().timeout(Duration.ofSeconds(30))
                    );
                    successCount++;
                    logger.info("✅ Retry successful for document: {}", docId);
                    
                } catch (Exception retryEx) {
                    logger.error("❌ Retry FAILED for document {}: {}", docId, retryEx.getMessage());
                    // Store for final retry
                    persistentlyFailedDocs.put(docId, doc);
                }
            }
        }

        return successCount;
    }
    
    
    
    

    private void replaceWithRetry(Collection collection, String docId, JsonObject doc)
            throws InterruptedException {

        int maxRetries = 5;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                collection.replace(docId, doc);
                return;
            } catch (TimeoutException | TemporaryFailureException e) {
                if (attempt == maxRetries) {
                    throw new RuntimeException("Replace failed after retries: " + docId, e);
                }
                Thread.sleep(2000L * attempt);
            }
        }
    }

    private void bulkInsertHistoryDocuments(Collection collection, List<JsonObject> historyDocuments) {

        for (JsonObject historyDoc : historyDocuments) {
            try {
                String historyKey = historyDoc.getString("parent_id") +
                        "::" + historyDoc.getString("child_table");
                String docId = "history::" + historyKey;

                collection.upsert(
                        docId,
                        historyDoc,
                        UpsertOptions.upsertOptions().timeout(Duration.ofSeconds(DEFAULT_TIMEOUT_SECONDS))
                );

            } catch (Exception e) {
                logger.error(" Failed to insert history document: {}", e.getMessage());
            }
        }
    }
    
    
    

    public Map<String, Object> getDocumentSizeReport() {
        Map<String, Object> report = new HashMap<>();

        long totalDocs = documentSizeTracker.size();
        long largeDocsCount = documentSizeTracker.values().stream()
                .filter(size -> size > DOCUMENT_SIZE_WARNING_THRESHOLD)
                .count();

        long avgSize = totalDocs > 0
                ? documentSizeTracker.values().stream().mapToLong(Long::longValue).sum() / totalDocs
                : 0;

        report.put("total_documents_tracked", totalDocs);
        report.put("large_documents_count", largeDocsCount);
        report.put("average_size_bytes", avgSize);
        report.put("average_size_mb", avgSize / 1_000_000.0);

        return report;
    }

   

    private long getTotalRowCount(Connection conn, String tableName) throws SQLException {
        String countQuery = "SELECT COUNT(*) FROM `" + tableName + "`";
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(countQuery)) {
            if (rs.next()) {
                return rs.getLong(1);
            }
        }
        return 0;
    }

    private String generatePlainDocumentId(ResultSet resultSet, List<String> primaryKeys,
                                           ResultSetMetaData metaData) throws SQLException {
        if (primaryKeys != null && !primaryKeys.isEmpty()) {
            String firstPrimaryKey = primaryKeys.get(0);
            Object pkValue = resultSet.getObject(firstPrimaryKey);
            if (pkValue != null) {
                return pkValue.toString();
            }
        }

        for (int i = 1; i <= metaData.getColumnCount(); i++) {
            Object value = resultSet.getObject(i);
            if (value != null) {
                return value.toString();
            }
        }

        return UUID.randomUUID().toString();
    }

    private List<String> getTableColumnsEnhanced(Connection connection, String tableName) throws SQLException {
        List<String> columns = new ArrayList<>();
        DatabaseMetaData metaData = connection.getMetaData();
        String databaseName = connection.getCatalog();

        try (ResultSet columnResultSet = metaData.getColumns(databaseName, null, tableName, null)) {
            while (columnResultSet.next()) {
                String columnName = columnResultSet.getString("COLUMN_NAME");
                if (columnName != null && !columnName.trim().isEmpty()) {
                    columns.add(columnName);
                }
            }
        }

        return columns;
    }

    private List<String> getPrimaryKeyColumns(Connection connection, String databaseName, String tableName) throws SQLException {
        List<String> primaryKeyColumns = new ArrayList<>();
        DatabaseMetaData metaData = connection.getMetaData();

        try (ResultSet primaryKeys = metaData.getPrimaryKeys(databaseName, null, tableName)) {
            while (primaryKeys.next()) {
                String pkColumnName = primaryKeys.getString("COLUMN_NAME");
                primaryKeyColumns.add(pkColumnName);
            }
        }

        return primaryKeyColumns;
    }

    private String buildDynamicSelectQuery(String tableName, List<String> columns) {
        StringBuilder queryBuilder = new StringBuilder();
        queryBuilder.append("SELECT ");

        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) queryBuilder.append(", ");
            queryBuilder.append("`").append(columns.get(i)).append("`");
        }

        queryBuilder.append(" FROM `").append(tableName).append("`");
        return queryBuilder.toString();
    }

    private JsonObject createDynamicDocument(ResultSet rs) throws SQLException {
        JsonObject jsonObject = JsonObject.create();
        ResultSetMetaData metaData = rs.getMetaData();
        int columnCount = metaData.getColumnCount();

        for (int i = 1; i <= columnCount; i++) {
            String columnName = metaData.getColumnName(i);
            int jdbcType = metaData.getColumnType(i);
            Object value = rs.getObject(i);

            Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(value, jdbcType, columnName);
            jsonObject.put(columnName, convertedValue);
        }

        return jsonObject;
    }

    private void closeConnection(Connection connection) {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
        } catch (SQLException e) {
           
        }
    }
}
