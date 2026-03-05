


package com.service;

import com.couchbase.client.java.kv.GetResult;
import com.couchbase.client.java.json.JsonObject;
import com.dto.MariadbConnectionRequestDTO;

import java.util.Set;
import java.util.HashSet;
import java.util.Arrays;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.*;
import com.model.Relationship;
import com.util.DynamicIdFieldDetector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.EventData;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong; // 🔥 ADD THIS
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.io.Serializable;
import java.sql.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.time.Instant; // 🔥 ADD THIS

@Service
public class CDCService {
    private static final Logger logger = LoggerFactory.getLogger(CDCService.class);

    @Autowired
    private MariadbConnectionService mySQLConnectionService;

    @Autowired
    private CouchbaseSyncService couchbaseSyncService;

    @Autowired
    private StrictRelationshipDetector relationshipDetector;

    @Autowired
    private MigrationStateTracker migrationStateTracker;
    
    
    

    @Autowired
    private WebSocketProgressService progressService;
    
    

    
    private final Map<String, BinaryLogClient> activeClients = new ConcurrentHashMap<>();
    
    
    private final Map<String, TableCDCConfig> tableCDCConfigs = new ConcurrentHashMap<>();
    
    
    private final Map<String, MariadbConnectionRequestDTO> tableToMySQLConfigMap = new ConcurrentHashMap<>();
    
  
    private final Map<String, Map<String, Relationship>> databaseRelationshipsMap = new ConcurrentHashMap<>();
    
    
    private final Map<String, Set<String>> databaseRootTables = new ConcurrentHashMap<>();
    
    
    private final Map<String, Map<Long, String>> clientTableMaps = new ConcurrentHashMap<>();
    
    
    private final Map<String, Boolean> parentMigrationInProgress = new ConcurrentHashMap<>();
    
    private final Map<String, List<CDCPendingJob>> pendingChildUpdates = new ConcurrentHashMap<>();
    
    
    private final Map<String, String> cachedPrimaryKeyFields = new ConcurrentHashMap<>();
    

 private final Map<String, Set<String>> jobToTablesMap = new ConcurrentHashMap<>();
    
 
    private final Map<String, AtomicLong> cdcInsertCounts = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> cdcUpdateCounts = new ConcurrentHashMap<>(); 
    private final Map<String, AtomicLong> cdcDeleteCounts = new ConcurrentHashMap<>(); 
    private final Map<String, AtomicLong> cdcTotalCounts = new ConcurrentHashMap<>();  

    
    private final Map<String, String> tableJobIds = new ConcurrentHashMap<>(); 
    
    
    
    private void handleStandaloneInsertWithProtection(
            String tableName,
            String documentId,
            Map<String, Object> document,
            TableCDCConfig config,
            String database,
            long eventTimestamp) {

       
        couchbaseSyncService.insertDocumentWithCAS(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                documentId,
                document,
                eventTimestamp
        );

        logger.info(" Inserted document with race protection: {}", documentId);

        
        String jobId = extractJobIdFromConfig(database, tableName);
        incrementInsertCount(database, tableName, jobId);
    }


    public static class TableCDCConfig {
        private String database;
        private String tableName;
        private String bucket;
        private String scope;
        private String collection;

        public TableCDCConfig(String database, String tableName, String bucket, String scope, String collection) {
            this.database = database;
            this.tableName = tableName;
            this.bucket = bucket;
            this.scope = scope;
            this.collection = collection;
        }

        public String getDatabase() { return database; }
        public String getTableName() { return tableName; }
        public String getBucket() { return bucket; }
        public String getScope() { return scope; }
        public String getCollection() { return collection; }
    }
    
   
    private static class CDCPendingJob {
        String tableName;
        String childId;
        Map<String, Object> childData;
        Map<String, Object> changedFields;
        long eventTimestamp;
        boolean isDelete = false;
        
        CDCPendingJob(String tableName, String childId, Map<String, Object> childData, 
                     Map<String, Object> changedFields, long eventTimestamp) {
            this.tableName = tableName;
            this.childId = childId;
            this.childData = childData;
            this.changedFields = changedFields;
            this.eventTimestamp = eventTimestamp;
        }
        
        CDCPendingJob(String tableName, String childId, Map<String, Object> childData, 
                     long eventTimestamp, boolean isDelete) {
            this(tableName, childId, childData, null, eventTimestamp);
            this.isDelete = isDelete;
        }
    }

    
    
    
    private Object queryGrandparentId(Connection conn, String parentTable, String parentPK,
                                     Object parentId, String parentGrandparentFK) {
        String query = "SELECT `" + parentGrandparentFK + "` FROM `" + parentTable + 
                      "` WHERE `" + parentPK + "` = ?";

        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setObject(1, parentId);
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                Object gpId = rs.getObject(1);
                logger.debug("   SQL: {} with {} = {} → {}", query, parentPK, parentId, gpId);
                return gpId;
            }
        } catch (SQLException e) {
            logger.error(" Error querying grandparent ID: {}", e.getMessage());
        }

        return null;
    }
    
   
    private boolean checkIfParentExists(String parentId, TableCDCConfig config) {
        try {
            return couchbaseSyncService.documentExists(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                parentId
            );
        } catch (Exception e) {
            logger.warn(" Error checking if parent exists: {}", e.getMessage());
            return false;
        }
    }
    
   
    private void removeChildFromParentDuringMigration(String parentId, String parentTable, 
                                                     String childTable, String childId,
                                                     TableCDCConfig config, String database) {
        try {
            logger.info("🔗 During migration DELETE: Removing child {} from parent {}.{}", 
                       childId, parentTable, parentId);
            
            
            migrationStateTracker.markRowDeleted(database, childTable, childId);
            migrationStateTracker.markRowMigrated(database, childTable, childId);
            
           
            boolean parentExistsInCouchbase = couchbaseSyncService.documentExists(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                parentId
            );
            
            if (parentExistsInCouchbase) {
                logger.info(" Parent {}.{} exists in Couchbase - IMMEDIATE removal", parentTable, parentId);
                
                
                Map<String, Object> childData = new HashMap<>();
                childData.put(getPrimaryKeyField(childTable, database), childId);
                
                Map<String, Relationship> relationships = databaseRelationshipsMap.get(database);
                if (relationships != null) {
                    Relationship parentRel = findParentRelationship(childTable, relationships);
                    if (parentRel != null) {
                        String parentPK = parentRel.getParentPrimaryKey();
                        String childFK = parentRel.getChildForeignKey();
                        
                        
                        childData.put(childFK, parentId);
                        
                        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(childTable);
                        if (mysqlConfig != null) {
                            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
                            try {
                               
                                Relationship grandparentRel = findParentRelationship(parentTable, relationships);
                                
                                if (grandparentRel != null) {
                                    logger.info(" 3-LEVEL NESTING DURING MIGRATION DELETE: {} -> {} -> {}", 
                                              childTable, parentTable, grandparentRel.getParentTable());
                                    
                                    
                                    Object grandparentId = queryGrandparentId(conn, parentTable, 
                                                                             parentRel.getParentPrimaryKey(),
                                                                             parentId, 
                                                                             grandparentRel.getChildForeignKey());
                                    
                                    if (grandparentId != null) {
                                        String grandparentTable = grandparentRel.getParentTable();
                                        String grandparentPK = grandparentRel.getParentPrimaryKey();
                                        
                                        logger.info(" Removing from grandparent: {}.{}", grandparentTable, grandparentId);
                                        
                                        couchbaseSyncService.removeGrandchildFromGrandparent(
                                            config.getBucket(),
                                            config.getScope(),
                                            config.getCollection(),
                                            grandparentTable,
                                            grandparentId.toString(),
                                            grandparentPK,
                                            parentTable,
                                            parentId,
                                            childTable,
                                            childData,
                                            conn,
                                            database
                                        );
                                        
                                        logger.info(" IMMEDIATELY REMOVED grandchild {} from {}.{} (during migration)", 
                                                  childId, grandparentTable, grandparentId);
                                    } else {
                                        
                                        couchbaseSyncService.removeChildFromParent(
                                            config.getBucket(),
                                            config.getScope(),
                                            config.getCollection(),
                                            parentTable,
                                            parentId,
                                            parentPK,
                                            childTable,
                                            childData,
                                            conn,
                                            database
                                        );
                                        
                                        logger.info("IMMEDIATELY REMOVED child {} from {}.{} (during migration, no grandparent)", 
                                                  childId, parentTable, parentId);
                                    }
                                } else {
                                   
                                    couchbaseSyncService.removeChildFromParent(
                                        config.getBucket(),
                                        config.getScope(),
                                        config.getCollection(),
                                        parentTable,
                                        parentId,
                                        parentPK,
                                        childTable,
                                        childData,
                                        conn,
                                        database
                                    );
                                    
                                    logger.info(" IMMEDIATELY REMOVED child {} from {}.{} (during migration)", 
                                              childId, parentTable, parentId);
                                }
                            } finally {
                                if (conn != null) conn.close();
                            }
                        }
                    }
                }
            } else {
                logger.info(" Parent {}.{} not in Couchbase yet - marking as deleted for later filtering", 
                           parentTable, parentId);
                
            }
            
        } catch (Exception e) {
            logger.error(" Error in removeChildFromParentDuringMigration: {}", e.getMessage(), e);
        }
    }
    
    
    private String getPrimaryKeyField(String tableName, String database) {
        String cacheKey = tableName + "." + database;
        if (cachedPrimaryKeyFields.containsKey(cacheKey)) {
            return cachedPrimaryKeyFields.get(cacheKey);
        }
        
        try {
            MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
            if (mysqlConfig == null) return tableName + "_id";
            
            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
            try {
                String pkField = DynamicIdFieldDetector.determineIdField(conn, database, tableName);
                if (pkField != null) {
                    cachedPrimaryKeyFields.put(cacheKey, pkField);
                    return pkField;
                }
            } finally {
                if (conn != null) conn.close();
            }
        } catch (Exception e) {
            logger.warn(" Could not get primary key field for {}: {}", tableName, e.getMessage());
        }
        
        return tableName + "_id";
    }
    
    
    private String getChildIdField(String childTable, String database) {
        try {
            MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(childTable);
            if (mysqlConfig == null) {
                return childTable + "_id";
            }
            
            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
            try {
                return DynamicIdFieldDetector.determineIdField(conn, database, childTable);
            } finally {
                if (conn != null) conn.close();
            }
        } catch (Exception e) {
            logger.warn(" Could not get child ID field for {}: {}", childTable, e.getMessage());
            return childTable + "_id";
        }
    }
    
    
    private boolean checkDocumentExistsInCouchbase(TableCDCConfig config, String documentId) {
        try {
            return couchbaseSyncService.documentExists(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                documentId
            );
        } catch (Exception e) {
            logger.warn(" Error checking if document exists: {}", e.getMessage());
            return false;
        }
    }
    
    
    private void processPendingChildUpdates(String migrationKey, String parentId, 
                                          String parentTable, TableCDCConfig config, 
                                          String database) {
        
        List<CDCPendingJob> pendingJobs = pendingChildUpdates.remove(migrationKey);
        if (pendingJobs == null || pendingJobs.isEmpty()) return;
        
        logger.info(" Processing {} pending child updates for parent {}.{}", 
                   pendingJobs.size(), parentTable, parentId);
        
        List<CDCPendingJob> remainingJobs = new ArrayList<>();
        
        for (CDCPendingJob job : pendingJobs) {
            try {
                if (job.isDelete) {
                    logger.info("    Processing queued DELETE for child {}.{}", job.tableName, job.childId);
                 
                    migrationStateTracker.markRowDeleted(database, job.tableName, job.childId);
                    migrationStateTracker.markRowMigrated(database, job.tableName, job.childId);
                } else {
                    remainingJobs.add(job);
                }
            } catch (Exception e) {
                logger.error(" Error processing pending DELETE for child {}.{}: {}", 
                            job.tableName, job.childId, e.getMessage());
            }
        }
        
        for (CDCPendingJob job : remainingJobs) {
            try {
                logger.info("    Processing pending update for child {}.{}", job.tableName, job.childId);
                
                Map<String, Relationship> relationships = databaseRelationshipsMap.get(database);
                
                if (job.changedFields != null && !job.changedFields.isEmpty()) {
                    handleChildUpdateWithParentCheck(job.tableName, job.childData, job.changedFields, 
                                                    relationships, config, database, job.eventTimestamp);
                } else {
                    handleChildInsert(job.tableName, job.childData, relationships, 
                                     config, database, job.eventTimestamp);
                }
                
            } catch (Exception e) {
                logger.error(" Error processing pending child update: {}", e.getMessage(), e);
            }
        }
        
        logger.info(" Processed all pending child updates for parent {}.{}", parentTable, parentId);
    }
    
    

    

    
    private void handleInsert(Event event, String database, String tableName) throws Exception {
        WriteRowsEventData data = (WriteRowsEventData) event.getData();
        List<Serializable[]> rows = data.getRows();

        String jobId = extractJobIdFromConfig(database, tableName);

        for (Serializable[] row : rows) {
            Map<String, Object> document = convertRowToDocumentViaJDBC(row, database, tableName);
            cleanDocumentFromMetadata(document);

            Map<String, Relationship> relationships = databaseRelationshipsMap.get(database);
            if (relationships != null && isChildTable(tableName, relationships)) {
               
                handleChildInsert(tableName, document, relationships, 
                                tableCDCConfigs.get(database + "." + tableName), 
                                database, event.getHeader().getTimestamp());
                
               
                incrementInsertCount(database, tableName, jobId);
            } else {
              
                handleStandaloneInsert(tableName, document, 
                                     tableCDCConfigs.get(database + "." + tableName), 
                                     database, event.getHeader().getTimestamp());
                
                incrementInsertCount(database, tableName, jobId);
            }
        }
    }
    
    
    
    private void incrementInsertCount(String database, String tableName, String jobId) {
        
        logger.info(" incrementInsertCount called for {}.{}", database, tableName);
        
        String key = getCdcKey(database, tableName);
        cdcInsertCounts.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
        cdcTotalCounts.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
        
       
        long newCount = cdcInsertCounts.get(key).get();
        logger.info(" Insert count for {} is now: {}", key, newCount);
        
        sendCdcCountUpdate(database, tableName, jobId);
    }

    
    
  
    

    
    private void handleUpdate(Event event, String database, String tableName) throws Exception {
        UpdateRowsEventData data = (UpdateRowsEventData) event.getData();
        List<Map.Entry<Serializable[], Serializable[]>> rows = data.getRows();

        String jobId = extractJobIdFromConfig(database, tableName);

        for (Map.Entry<Serializable[], Serializable[]> row : rows) {
            Serializable[] after = row.getValue();
            Map<String, Object> newDocument = convertRowToDocumentViaJDBC(after, database, tableName);
            cleanDocumentFromMetadata(newDocument);

            Map<String, Object> changedFields = detectChangedFields(row.getKey(), after, database, tableName);

            if (changedFields.isEmpty()) {
                continue;
            }

            Map<String, Relationship> relationships = databaseRelationshipsMap.get(database);
            if (relationships != null && isChildTable(tableName, relationships)) {
                
                handleChildUpdateWithParentCheck(tableName, newDocument, changedFields, 
                                               relationships, tableCDCConfigs.get(database + "." + tableName), 
                                               database, event.getHeader().getTimestamp());
                
               
                incrementUpdateCount(database, tableName, jobId);
            } else {
                
                handleStandaloneUpdateWithProtection(tableName, newDocument, changedFields,
                                                    tableCDCConfigs.get(database + "." + tableName),
                                                    database, event.getHeader().getTimestamp());
                
                incrementUpdateCount(database, tableName, jobId);
            }
        }
    }

    
    
    private void incrementUpdateCount(String database, String tableName, String jobId) {
        logger.info(" incrementUpdateCount called for {}.{}", database, tableName);
        
        String key = getCdcKey(database, tableName);
        cdcUpdateCounts.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
        cdcTotalCounts.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
        
        long newCount = cdcUpdateCounts.get(key).get();
        logger.info(" Update count for {} is now: {}", key, newCount);
        
        sendCdcCountUpdate(database, tableName, jobId);
    }
    

    

    
    
    private void handleDelete(Event event, String database, String tableName) throws Exception {
        DeleteRowsEventData data = (DeleteRowsEventData) event.getData();
        List<Serializable[]> rows = data.getRows();

        String jobId = extractJobIdFromConfig(database, tableName);

        for (Serializable[] row : rows) {
            Map<String, Object> document = convertRowToDocumentFromBinlog(row, database, tableName);

            Map<String, Relationship> relationships = databaseRelationshipsMap.get(database);
            if (relationships != null && isChildTable(tableName, relationships)) {
               
                handleChildDelete(tableName, document, relationships, 
                                tableCDCConfigs.get(database + "." + tableName), database);
                
                
                incrementDeleteCount(database, tableName, jobId);
            } else {
               
                handleStandaloneDelete(tableName, document, 
                                     tableCDCConfigs.get(database + "." + tableName), database);
                
                incrementDeleteCount(database, tableName, jobId);
            }
        }
    }

   

    
    public void startCDC(String database, String tableName, String bucket, String scope, String collection) throws Exception {
        String key = database + "." + tableName;

        if (activeClients.containsKey(key)) {
            logger.warn(" CDC already running for: {}", key);
            return;
        }

        
        resetCdcCounts(database, tableName);
        logger.info(" Reset CDC counts for {} - starting fresh for new migration", key);

        TableCDCConfig config = new TableCDCConfig(database, tableName, bucket, scope, collection);
        tableCDCConfigs.put(key, config);

        MariadbConnectionRequestDTO mysqlConfig = mySQLConnectionService.getStoredConnectionConfig();
        if (mysqlConfig == null) {
            throw new RuntimeException("MySQL connection not configured");
        }

        tableToMySQLConfigMap.put(tableName, mysqlConfig);

        if (!databaseRelationshipsMap.containsKey(database)) {
            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
            try {
                List<String> allTables = getAllTablesInDatabase(conn, database);
                Map<String, Relationship> relationships = relationshipDetector.detectAllRelationships(conn, database, allTables);
                databaseRelationshipsMap.put(database, relationships);

                Set<String> rootTables = determineRootTables(relationships, allTables);
                databaseRootTables.put(database, rootTables);

                logger.info(" Detected {} relationships in database {}", relationships.size(), database);
                for (Relationship rel : relationships.values()) {
                    logger.info("    {} ({}) -> {} ({}) via {}",
                        rel.getParentTable(), rel.getParentPrimaryKey(),
                        rel.getChildTable(), rel.getChildForeignKey(),
                        rel.getRelationshipType());
                }

                logger.info(" Root tables in {}: {}", database, rootTables);

            } finally {
                if (conn != null) conn.close();
            }
        }

        BinaryLogClient client = new BinaryLogClient(
            mysqlConfig.getHost(),
            Integer.parseInt(mysqlConfig.getPort()),
            mysqlConfig.getUsername(),
            mysqlConfig.getPassword()
        );

        client.setServerId(client.getServerId() + tableName.hashCode());

        client.registerEventListener(event -> {
            try {
                handleBinlogEvent(event, database, tableName);
            } catch (Exception e) {
                logger.error(" Error processing binlog event for {}: {}", tableName, e.getMessage(), e);
            }
        });

        new Thread(() -> {
            try {
                client.connect();
            } catch (Exception e) {
                logger.error(" CDC connection failed for {}: {}", key, e.getMessage());
                activeClients.remove(key);
            }
        }, "CDC-" + key).start();

        activeClients.put(key, client);
        logger.info(" CDC started: {} → {}.{}.{}", key, bucket, scope, collection);
    }

    
    private List<String> getAllTablesInDatabase(Connection conn, String database) throws SQLException {
        List<String> tables = new ArrayList<>();
        String query = "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES " +
                      "WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE'";
        
        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setString(1, database);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    tables.add(rs.getString("TABLE_NAME"));
                }
            }
        }
        return tables;
    }

   
    private Set<String> determineRootTables(Map<String, Relationship> relationships, List<String> allTables) {
        Set<String> childTables = new HashSet<>();
        
        for (Relationship rel : relationships.values()) {
            childTables.add(rel.getChildTable().toLowerCase());
        }
        
        Set<String> rootTables = new HashSet<>();
        for (String table : allTables) {
            if (!childTables.contains(table.toLowerCase())) {
                rootTables.add(table);
            }
        }
        
        return rootTables;
    }

    
    private void handleBinlogEvent(Event event, String database, String expectedTableName) throws Exception {
        EventType eventType = event.getHeader().getEventType();

        if (eventType == EventType.TABLE_MAP) {
            TableMapEventData tableMapData = (TableMapEventData) event.getData();
            String actualTableName = tableMapData.getTable();
            long tableId = tableMapData.getTableId();
            
            String clientKey = database + "." + expectedTableName;
            clientTableMaps.computeIfAbsent(clientKey, k -> new ConcurrentHashMap<>())
                           .put(tableId, actualTableName);
            
            logger.debug(" TABLE_MAP: tableId={} -> {} (client: {})", tableId, actualTableName, clientKey);
            return;
        }

        if (eventType == EventType.EXT_WRITE_ROWS || eventType == EventType.WRITE_ROWS ||
            eventType == EventType.EXT_UPDATE_ROWS || eventType == EventType.UPDATE_ROWS ||
            eventType == EventType.EXT_DELETE_ROWS || eventType == EventType.DELETE_ROWS) {
            
            long tableId = getTableIdFromEvent(event);
            String clientKey = database + "." + expectedTableName;
            Map<Long, String> tableMap = clientTableMaps.get(clientKey);
            
            if (tableMap == null) {
                logger.warn(" No table map for client {}, skipping event", clientKey);
                return;
            }
            
            String actualTableName = tableMap.get(tableId);
            
            if (actualTableName == null || !expectedTableName.equalsIgnoreCase(actualTableName)) {
                logger.debug(" Skipping {} event for table {} (expected {})", 
                    eventType, actualTableName, expectedTableName);
                return;
            }
            
            logger.debug(" Processing {} event for table {} (tableId={})", 
                eventType, actualTableName, tableId);
        }

        if (eventType == EventType.EXT_WRITE_ROWS || eventType == EventType.WRITE_ROWS) {
            handleInsert(event, database, expectedTableName);
        } else if (eventType == EventType.EXT_UPDATE_ROWS || eventType == EventType.UPDATE_ROWS) {
            handleUpdate(event, database, expectedTableName);
        } else if (eventType == EventType.EXT_DELETE_ROWS || eventType == EventType.DELETE_ROWS) {
            handleDelete(event, database, expectedTableName);
        }
    }

    
    private long getTableIdFromEvent(Event event) {
        EventData eventData = event.getData();
        
        if (eventData instanceof WriteRowsEventData) {
            return ((WriteRowsEventData) eventData).getTableId();
        } else if (eventData instanceof UpdateRowsEventData) {
            return ((UpdateRowsEventData) eventData).getTableId();
        } else if (eventData instanceof DeleteRowsEventData) {
            return ((DeleteRowsEventData) eventData).getTableId();
        }
        
        return -1;
    }

    
    private Map<String, Object> detectChangedFields(Serializable[] before, Serializable[] after, 
                                                     String database, String tableName) throws SQLException {
        Map<String, Object> changedFields = new HashMap<>();
        
        if (before == null || before.length != after.length) {
            logger.warn(" No before data or length mismatch, querying all current values");
            return queryCurrentValuesFromMySQL(after, database, tableName);
        }
        
        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return changedFields;
        }
        
        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
        
        try {
            List<ColumnMetadata> columnMetadata = getColumnMetadata(conn, database, tableName);
            
            Set<String> changedFieldNames = new HashSet<>();
            
            for (int i = 0; i < after.length && i < columnMetadata.size(); i++) {
                ColumnMetadata meta = columnMetadata.get(i);
                String columnName = meta.columnName;
                int jdbcType = meta.jdbcType;
                
                Object oldRawValue = before[i];
                Object newRawValue = after[i];
                
                if (isComplexType(jdbcType)) {
                    if (!Objects.equals(oldRawValue, newRawValue)) {
                        changedFieldNames.add(columnName);
                        logger.debug("    Complex field changed (will query MySQL): {}", columnName);
                    }
                } else {
                    Object oldConvertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                        oldRawValue, jdbcType, columnName
                    );
                    Object newConvertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                        newRawValue, jdbcType, columnName
                    );
                    
                    if (!areValuesEqual(oldConvertedValue, newConvertedValue)) {
                        changedFieldNames.add(columnName);
                        logger.debug("    Scalar field changed: {}", columnName);
                    }
                }
            }
            
            if (!changedFieldNames.isEmpty()) {
                Map<String, Object> mysqlValues = querySpecificFieldsFromMySQL(
                    after, database, tableName, changedFieldNames, columnMetadata
                );
                changedFields.putAll(mysqlValues);
            }
            
        } finally {
            if (conn != null) conn.close();
        }
        
        logger.info(" Detected {} changed field(s) for {}: {}", 
            changedFields.size(), tableName, changedFields.keySet());
        
        return changedFields;
    }

    
    private boolean isComplexType(int jdbcType) {
        return jdbcType == Types.BLOB ||
               jdbcType == Types.BINARY ||
               jdbcType == Types.VARBINARY ||
               jdbcType == Types.LONGVARBINARY ||
               jdbcType == Types.CLOB ||
               jdbcType == Types.NCLOB ||
               jdbcType == Types.OTHER;
    }

   
    private Map<String, Object> querySpecificFieldsFromMySQL(Serializable[] after,
                                                              String database,
                                                              String tableName,
                                                              Set<String> changedFieldNames,
                                                              List<ColumnMetadata> allMetadata) throws SQLException {
        Map<String, Object> fieldValues = new HashMap<>();
        
        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return fieldValues;
        }
        
        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
        
        try {
            String pkField = DynamicIdFieldDetector.determineIdField(conn, database, tableName);
            Object pkValue = null;
            
            for (int i = 0; i < after.length && i < allMetadata.size(); i++) {
                if (allMetadata.get(i).columnName.equals(pkField)) {
                    pkValue = after[i];
                    break;
                }
            }
            
            if (pkValue == null) {
                throw new SQLException("Cannot find primary key value");
            }
            
            StringBuilder queryBuilder = new StringBuilder("SELECT ");
            queryBuilder.append(String.join(", ", changedFieldNames));
            queryBuilder.append(" FROM `").append(tableName).append("` WHERE `")
                       .append(pkField).append("` = ?");
            
            String query = queryBuilder.toString();
            logger.debug(" Querying MySQL for changed fields: {}", query);
            
            try (PreparedStatement stmt = conn.prepareStatement(query)) {
                stmt.setObject(1, pkValue);
                
                try (ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) {
                        ResultSetMetaData metaData = rs.getMetaData();
                        int columnCount = metaData.getColumnCount();
                        
                        for (int i = 1; i <= columnCount; i++) {
                            String columnName = metaData.getColumnName(i);
                            int jdbcType = metaData.getColumnType(i);
                            Object value = rs.getObject(i);
                            
                            Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                                value, jdbcType, columnName
                            );
                            
                            fieldValues.put(columnName, convertedValue);
                            logger.debug("   ✅ Queried from MySQL: {} = {}", columnName, 
                                convertedValue instanceof Map || convertedValue instanceof List 
                                    ? convertedValue.getClass().getSimpleName() 
                                    : convertedValue);
                        }
                    }
                }
            }
            
        } finally {
            if (conn != null) conn.close();
        }
        
        return fieldValues;
    }

    
    private boolean areValuesEqual(Object oldValue, Object newValue) {
        if (oldValue == null && newValue == null) return true;
        if (oldValue == null || newValue == null) return false;
        
        if (oldValue instanceof Map && newValue instanceof Map) {
            return mapsAreEqual((Map<?, ?>) oldValue, (Map<?, ?>) newValue);
        }
        
        if (oldValue instanceof List && newValue instanceof List) {
            return listsAreEqual((List<?>) oldValue, (List<?>) newValue);
        }
        
        if (oldValue instanceof byte[] && newValue instanceof byte[]) {
            return Arrays.equals((byte[]) oldValue, (byte[]) newValue);
        }
        
        if (oldValue instanceof String && newValue instanceof String) {
            String oldStr = (String) oldValue;
            String newStr = (String) newValue;
            
            if (oldStr.startsWith("0x") && newStr.startsWith("0x")) {
                return oldStr.equalsIgnoreCase(newStr);
            }
        }
        
        return Objects.equals(oldValue, newValue);
    }

   
    private boolean mapsAreEqual(Map<?, ?> map1, Map<?, ?> map2) {
        if (map1.size() != map2.size()) return false;
        
        for (Map.Entry<?, ?> entry : map1.entrySet()) {
            Object key = entry.getKey();
            if (!areValuesEqual(entry.getValue(), map2.get(key))) {
                return false;
            }
        }
        
        return true;
    }

   
    private boolean listsAreEqual(List<?> list1, List<?> list2) {
        if (list1.size() != list2.size()) return false;
        
        for (int i = 0; i < list1.size(); i++) {
            if (!areValuesEqual(list1.get(i), list2.get(i))) {
                return false;
            }
        }
        
        return true;
    }

    private Map<String, Object> queryCurrentValuesFromMySQL(Serializable[] after, 
                                                             String database, 
                                                             String tableName) throws SQLException {
        Map<String, Object> currentValues = new HashMap<>();
        
        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return currentValues;
        }
        
        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
        
        try {
            List<ColumnMetadata> columnMetadata = getColumnMetadata(conn, database, tableName);
            String pkField = DynamicIdFieldDetector.determineIdField(conn, database, tableName);
            
            Object pkValue = null;
            for (int i = 0; i < after.length && i < columnMetadata.size(); i++) {
                if (columnMetadata.get(i).columnName.equals(pkField)) {
                    pkValue = after[i];
                    break;
                }
            }
            
            if (pkValue == null) {
                throw new SQLException("Cannot find primary key value");
            }
            
            String query = "SELECT * FROM `" + tableName + "` WHERE `" + pkField + "` = ?";
            
            try (PreparedStatement stmt = conn.prepareStatement(query)) {
                stmt.setObject(1, pkValue);
                
                try (ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) {
                        ResultSetMetaData metaData = rs.getMetaData();
                        int columnCount = metaData.getColumnCount();
                        
                        for (int i = 1; i <= columnCount; i++) {
                            String columnName = metaData.getColumnName(i);
                            int jdbcType = metaData.getColumnType(i);
                            Object value = rs.getObject(i);
                            
                            Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                                value, jdbcType, columnName
                            );
                            
                            currentValues.put(columnName, convertedValue);
                        }
                    }
                }
            }
            
        } finally {
            if (conn != null) conn.close();
        }
        
        return currentValues;
    }
    
   
    private boolean isParentTable(String tableName, Map<String, Relationship> relationships) {
        if (relationships == null) return false;
        
        for (Relationship rel : relationships.values()) {
            if (rel.getParentTable().equalsIgnoreCase(tableName)) {
                return true;
            }
        }
        return false;
    }

 
    
    
    private boolean isChildTable(String tableName, Map<String, Relationship> relationships) {
        if (relationships == null) return false;
        
        for (Relationship rel : relationships.values()) {
            if (rel.getChildTable().equalsIgnoreCase(tableName)) {
                return true;
            }
        }
        return false;
    }

    
    private Relationship findParentRelationship(String childTable, Map<String, Relationship> relationships) {
        if (relationships == null) return null;
        
        for (Relationship rel : relationships.values()) {
            if (rel.getChildTable().equalsIgnoreCase(childTable)) {
                return rel;
            }
        }
        return null;
    }

    
    private void handleChildInsert(String childTable, Map<String, Object> childDocument,
                                   Map<String, Relationship> relationships,
                                   TableCDCConfig config, String database, 
                                   long eventTimestamp) throws SQLException {
        Relationship parentRel = findParentRelationship(childTable, relationships);
        if (parentRel == null) return;

        String parentTable = parentRel.getParentTable();
        String parentPK = parentRel.getParentPrimaryKey();
        String childFK = parentRel.getChildForeignKey();

        Object parentId = childDocument.get(childFK);
        if (parentId == null) return;
        
        String parentIdStr = parentId.toString();

        logger.info(" Table {} is a CHILD - adding to parent", childTable);
        logger.info(" Inserting child {} into parent {}.{}", childTable, parentTable, parentIdStr);

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(childTable);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for child table: {}", childTable);
            return;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            boolean parentExists = couchbaseSyncService.documentExists(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                parentIdStr
            );
            
            if (!parentExists) {
                logger.info(" Parent {}.{} not found. Checking if embedded in grandparent...", 
                           parentTable, parentIdStr);
                
               
                Relationship grandparentRel = findParentRelationship(parentTable, relationships);
                
                if (grandparentRel != null) {
                    String grandparentTable = grandparentRel.getParentTable();
                    String grandparentPK = grandparentRel.getParentPrimaryKey();
                    String parentGrandparentFK = grandparentRel.getChildForeignKey();

                    Object grandparentId = queryGrandparentId(conn, parentTable, parentPK, 
                                                             parentId, parentGrandparentFK);

                    if (grandparentId != null) {
                        String grandparentIdStr = grandparentId.toString();
                        
                        logger.info(" Parent is child of: {}.{}", grandparentTable, grandparentIdStr);
                        
                        boolean grandparentExists = couchbaseSyncService.documentExists(
                            config.getBucket(),
                            config.getScope(),
                            config.getCollection(),
                            grandparentIdStr
                        );
                        
                        if (grandparentExists) {
                           
                            logger.info(" Adding nested child to existing grandparent: {}.{}", 
                                      grandparentTable, grandparentIdStr);
                            
                            couchbaseSyncService.addGrandchildToGrandparent(
                                config.getBucket(),
                                config.getScope(),
                                config.getCollection(),
                                grandparentTable,
                                grandparentIdStr,
                                grandparentPK,
                                parentTable,
                                parentIdStr,
                                childTable,
                                childDocument,
                                conn,
                                database
                            );
                            
                            logger.info(" Added nested child to existing grandparent {}.{}", 
                                      grandparentTable, grandparentIdStr);
                            return; 
                        }
                    }
                }
                
                
                logger.info(" Migrating parent {}.{} with ALL children...", parentTable, parentIdStr);
                
                migrateParentWithChildren(parentIdStr, parentTable, childTable, childDocument, 
                                         relationships, config, database, eventTimestamp);
                
                return;
            }

            Relationship grandparentRel = findParentRelationship(parentTable, relationships);

            if (grandparentRel != null) {
                logger.info(" 3-LEVEL NESTING FOR INSERT: {} -> {} -> {}", 
                    childTable, parentTable, grandparentRel.getParentTable());

                String grandparentTable = grandparentRel.getParentTable();
                String grandparentPK = grandparentRel.getParentPrimaryKey();
                String parentGrandparentFK = grandparentRel.getChildForeignKey();

                Object grandparentId = queryGrandparentId(conn, parentTable, parentPK, 
                                                          parentId, parentGrandparentFK);

                if (grandparentId != null) {
                    logger.info(" Found grandparent: {}.{}", grandparentTable, grandparentId);
                    
                    boolean grandparentExists = couchbaseSyncService.documentExists(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        grandparentId.toString()
                    );
                    
                    if (!grandparentExists) {
                        logger.info(" Grandparent {}.{} not found. Migrating grandparent...", 
                                  grandparentTable, grandparentId);
                        migrateParentWithChildren(parentIdStr, parentTable, childTable, childDocument, 
                                                 relationships, config, database, eventTimestamp);
                        return;
                    }

                    couchbaseSyncService.addGrandchildToGrandparent(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        grandparentTable,
                        grandparentId.toString(),
                        grandparentPK,
                        parentTable,
                        parentId.toString(),
                        childTable,
                        childDocument,
                        conn,
                        database
                    );

                    logger.info(" Added grandchild to grandparent: {}.{}", grandparentTable, grandparentId);
                } else {
                    logger.warn(" Could not find grandparent for {}.{}", parentTable, parentId);
                }
            } else {
                couchbaseSyncService.addChildToParent(
                    config.getBucket(),
                    config.getScope(),
                    config.getCollection(),
                    parentTable,
                    parentIdStr,
                    parentPK,
                    childTable,
                    childDocument,
                    conn,
                    database
                );

                logger.info(" Added child to parent: {}.{}", parentTable, parentIdStr);
            }
        } finally {
            if (conn != null) conn.close();
        }
    }

    
    private void handleChildUpdateWithParentCheck(String childTable, Map<String, Object> childDocument,
                                       Map<String, Object> changedFields,
                                       Map<String, Relationship> relationships,
                                       TableCDCConfig config, String database,
                                       long eventTimestamp) throws SQLException {
        Relationship parentRel = findParentRelationship(childTable, relationships);
        if (parentRel == null) {
            logger.warn(" No parent relationship found for child table: {}", childTable);
            return;
        }

        String parentTable = parentRel.getParentTable();
        String parentPK = parentRel.getParentPrimaryKey();
        String childFK = parentRel.getChildForeignKey();

        Object parentId = childDocument.get(childFK);
        if (parentId == null) {
            logger.warn(" No foreign key value found in child document for {}: {}", childTable, childFK);
            return;
        }
        
        String parentIdStr = parentId.toString();

        logger.info(" Table {} is CHILD - updating in parent", childTable);
        logger.info(" Updating child {} in parent {}.{}", childTable, parentTable, parentIdStr);

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(childTable);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for child table: {}", childTable);
            return;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            boolean parentExists = couchbaseSyncService.documentExists(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                parentIdStr
            );
            
            if (!parentExists) {
                logger.info(" Parent {}.{} not found. Checking if embedded in grandparent...", 
                          parentTable, parentIdStr);
                
                
                Relationship grandparentRel = findParentRelationship(parentTable, relationships);
                
                if (grandparentRel != null) {
                    String grandparentTable = grandparentRel.getParentTable();
                    String grandparentPK = grandparentRel.getParentPrimaryKey();
                    String parentGrandparentFK = grandparentRel.getChildForeignKey();

                    Object grandparentId = queryGrandparentId(conn, parentTable, parentPK, 
                                                              parentId, parentGrandparentFK);

                    if (grandparentId != null) {
                        String grandparentIdStr = grandparentId.toString();
                        
                        logger.info("Parent is child of: {}.{}", grandparentTable, grandparentIdStr);
                        
                        boolean grandparentExists = couchbaseSyncService.documentExists(
                            config.getBucket(),
                            config.getScope(),
                            config.getCollection(),
                            grandparentIdStr
                        );
                        
                        if (grandparentExists) {
                            
                            logger.info(" Updating nested child in existing grandparent: {}.{}", 
                                      grandparentTable, grandparentIdStr);
                            
                            
                            String childId = getChildId(childDocument, childTable, database);
                            
                            
                            couchbaseSyncService.updateGrandchildInGrandparent(
                                config.getBucket(),
                                config.getScope(),
                                config.getCollection(),
                                grandparentTable,
                                grandparentIdStr,
                                grandparentPK,
                                parentTable,
                                parentIdStr,
                                childTable,
                                childDocument,
                                changedFields,
                                conn,
                                database
                            );
                            
                            logger.info(" Updated nested child {} in existing grandparent {}.{}", 
                                      childId, grandparentTable, grandparentIdStr);
                            return;
                        }
                    }
                }
                
            
                logger.info(" Migrating parent {}.{} with UPDATED child...", 
                          parentTable, parentIdStr);
                
                migrateParentWithChildren(parentIdStr, parentTable, childTable, childDocument, 
                                         relationships, config, database, eventTimestamp);
                
                return;
            }

            
            Relationship grandparentRel = findParentRelationship(parentTable, relationships);

            if (grandparentRel != null) {
                logger.info(" 3-LEVEL NESTING FOR UPDATE: {} -> {} -> {}", 
                    childTable, parentTable, grandparentRel.getParentTable());

                String grandparentTable = grandparentRel.getParentTable();
                String grandparentPK = grandparentRel.getParentPrimaryKey();
                String parentGrandparentFK = grandparentRel.getChildForeignKey();

                Object grandparentId = queryGrandparentId(conn, parentTable, parentPK, 
                                                          parentId, parentGrandparentFK);

                if (grandparentId != null) {
                    logger.info(" Found grandparent: {}.{}", grandparentTable, grandparentId);
                    
                    boolean grandparentExists = couchbaseSyncService.documentExists(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        grandparentId.toString()
                    );
                    
                    if (!grandparentExists) {
                        logger.info(" Grandparent {}.{} not found. Migrating parent with updated child...", 
                                  grandparentTable, grandparentId);
                        migrateParentWithChildren(parentIdStr, parentTable, childTable, childDocument, 
                                                 relationships, config, database, eventTimestamp);
                        return;
                    }

                    couchbaseSyncService.updateGrandchildInGrandparent(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        grandparentTable,
                        grandparentId.toString(),
                        grandparentPK,
                        parentTable,
                        parentId.toString(),
                        childTable,
                        childDocument,
                        changedFields,
                        conn,
                        database
                    );

                    logger.info(" Updated grandchild in grandparent: {}.{}", grandparentTable, grandparentId);
                } else {
                    logger.warn(" Could not find grandparent for {}.{}", parentTable, parentId);
                }
            } else {
                couchbaseSyncService.updateChildInParent(
                    config.getBucket(),
                    config.getScope(),
                    config.getCollection(),
                    parentTable,
                    parentIdStr,
                    parentPK,
                    childTable,
                    childDocument,
                    changedFields,
                    conn,
                    database
                );

                logger.info(" Updated child in parent: {}.{}", parentTable, parentIdStr);
            }
        } finally {
            if (conn != null) conn.close();
        }
    }
    
    private void migrateParentWithChildren(String parentId, String parentTable, 
                                         String childTable, Map<String, Object> childDocument,
                                         Map<String, Relationship> relationships,
                                         TableCDCConfig config, String database,
                                         long eventTimestamp) {
        String migrationKey = parentTable + ":" + parentId;
        
        synchronized (parentMigrationInProgress) {
            if (parentMigrationInProgress.containsKey(migrationKey)) {
                logger.info(" Parent {}.{} migration already in progress. Queueing child update...", 
                          parentTable, parentId);
                
                CDCPendingJob pendingJob = new CDCPendingJob(childTable, 
                    getChildId(childDocument, childTable, database), 
                    childDocument, null, eventTimestamp);
                
                pendingChildUpdates.computeIfAbsent(migrationKey, k -> new ArrayList<>())
                                  .add(pendingJob);
                return;
            }
            
            parentMigrationInProgress.put(migrationKey, true);
        }
        
        try {
            logger.info(" Migrating parent {}.{} with ALL children...", parentTable, parentId);
            
            MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(childTable);
            if (mysqlConfig == null) {
                logger.warn(" No MySQL config for table: {}", childTable);
                return;
            }
            
            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
            
            try {
                Map<String, Object> parentData = fetchCompleteParentData(parentId, parentTable, database);
                
                if (parentData == null || parentData.isEmpty()) {
                    logger.warn(" Parent {}.{} not found in MySQL", parentTable, parentId);
                    return;
                }
                
                Map<String, Object> completeDocument = buildCompleteParentDocumentWithDeletionCheck(
                    parentId, parentTable, parentData, relationships, config, database);
                
                Relationship grandparentRel = findParentRelationship(parentTable, relationships);
                
             
                if (grandparentRel != null) {
                    String grandparentTable = grandparentRel.getParentTable();
                    String parentGrandparentFK = grandparentRel.getChildForeignKey();
                    
                    Object grandparentId = parentData.get(parentGrandparentFK);
                    if (grandparentId != null) {
                        logger.info(" Parent is also child. Migrating grandparent {}.{}...", 
                                  grandparentTable, grandparentId);
                        
                        migrateGrandparentWithAllDescendants(grandparentId.toString(), grandparentTable,
                                                            parentId, parentTable, parentData,
                                                            relationships, config, database, eventTimestamp);
                    }
                } else {
                    
                    boolean documentExists = couchbaseSyncService.documentExists(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        parentId
                    );
                    
                    if (!documentExists) {
                        couchbaseSyncService.insertDocument(
                            config.getBucket(),
                            config.getScope(),
                            config.getCollection(),
                            parentId,
                            completeDocument
                        );
                        
                        logger.info("✅ Successfully migrated parent {}.{} with all children", parentTable, parentId);
                    } else {
                       
                        logger.info("📝 Parent {}.{} already exists - updating with new child data", parentTable, parentId);
                        
                        couchbaseSyncService.updateDocumentWithCAS(
                            config.getBucket(),
                            config.getScope(),
                            config.getCollection(),
                            parentId,
                            completeDocument,
                            0L 
                        );
                    }
                    
                    processPendingChildUpdates(migrationKey, parentId, parentTable, config, database);
                }
                
            } finally {
                if (conn != null) conn.close();
            }
            
        } catch (Exception e) {
            logger.error(" Error migrating parent {}.{}: {}", parentTable, parentId, e.getMessage(), e);
        } finally {
            parentMigrationInProgress.remove(migrationKey);
            logger.info(" Parent {}.{} migration completed", parentTable, parentId);
        }
    }
    
    
    private Map<String, Object> buildCompleteParentDocumentWithDeletionCheck(String parentId, String parentTable,
                                                                           Map<String, Object> parentData,
                                                                           Map<String, Relationship> relationships,
                                                                           TableCDCConfig config, String database) 
                                                                           throws SQLException {
        Map<String, Object> document = new HashMap<>();
        
        document.putAll(parentData);
        document.put("_type", parentTable);
        
        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(parentTable);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", parentTable);
            return document;
        }
        
        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
        
        try {
            for (Relationship rel : relationships.values()) {
                if (rel.getParentTable().equalsIgnoreCase(parentTable)) {
                    String childTable = rel.getChildTable();
                    String childFK = rel.getChildForeignKey();
                    String parentPK = rel.getParentPrimaryKey();
                    
                    List<Map<String, Object>> allChildren = fetchAllChildrenForParent(
                        conn, parentId, parentPK, childTable, childFK, database);
                    
                    List<Map<String, Object>> activeChildren = new ArrayList<>();
                    for (Map<String, Object> child : allChildren) {
                        String childId = getChildIdFromDocument(child, childTable, database);
                        
                        if (childId != null) {
                            boolean isDeleted = migrationStateTracker.isRowDeleted(database, childTable, childId);
                            
                            if (!isDeleted) {
                                activeChildren.add(child);
                                logger.debug("    Including child {} in parent {}", childId, parentId);
                            } else {
                                logger.info(" Excluding deleted child {} from parent {}", childId, parentId);
                            }
                        }
                    }
                    
                    if (!activeChildren.isEmpty()) {
                        String childFieldName = childTable.toLowerCase() + "s";
                        document.put(childFieldName, activeChildren);
                        logger.info("   Added {} {} for parent {} (filtered from {})", 
                                  activeChildren.size(), childFieldName, parentId, allChildren.size());
                    } else {
                        logger.info(" No active children found for parent {} (all may have been deleted)", parentId);
                    }
                }
            }
            
        } finally {
            if (conn != null) conn.close();
        }
        
        return document;
    }
    
    
    private String getChildIdFromDocument(Map<String, Object> childDocument, String childTable, String database) {
        try {
            MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(childTable);
            if (mysqlConfig == null) return null;
            
            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
            try {
                String pkField = DynamicIdFieldDetector.determineIdField(conn, database, childTable);
                if (pkField != null) {
                    Object idValue = childDocument.get(pkField);
                    return idValue != null ? idValue.toString() : null;
                }
            } finally {
                if (conn != null) conn.close();
            }
        } catch (Exception e) {
            logger.debug(" Could not get child ID for {}: {}", childTable, e.getMessage());
        }
        return null;
    }
    
   
    private Map<String, Object> buildCompleteParentDocument(String parentId, String parentTable,
                                                           Map<String, Object> parentData,
                                                           Map<String, Relationship> relationships,
                                                           TableCDCConfig config, String database) 
                                                           throws SQLException {
        return buildCompleteParentDocumentWithDeletionCheck(parentId, parentTable, parentData, 
                                                          relationships, config, database);
    }
    
   
    private Map<String, Object> fetchCompleteParentData(String parentId, String parentTable, String database) 
                                                        throws SQLException {
        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(parentTable);
        if (mysqlConfig == null) return null;
        
        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
        
        try {
            String pkField = DynamicIdFieldDetector.determineIdField(conn, database, parentTable);
            
            String query = "SELECT * FROM `" + parentTable + "` WHERE `" + pkField + "` = ?";
            
            try (PreparedStatement stmt = conn.prepareStatement(query)) {
                stmt.setString(1, parentId);
                
                try (ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) {
                        Map<String, Object> parentData = new HashMap<>();
                        ResultSetMetaData metaData = rs.getMetaData();
                        int columnCount = metaData.getColumnCount();
                        
                        for (int i = 1; i <= columnCount; i++) {
                            String columnName = metaData.getColumnName(i);
                            int jdbcType = metaData.getColumnType(i);
                            Object value = rs.getObject(i);
                            
                            Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                                value, jdbcType, columnName
                            );
                            
                            parentData.put(columnName, convertedValue);
                        }
                        
                        cleanDocumentFromMetadata(parentData);
                        
                        return parentData;
                    }
                }
            }
            
        } finally {
            if (conn != null) conn.close();
        }
        
        return null;
    }
    
   
    private List<Map<String, Object>> fetchAllChildrenForParent(Connection conn, String parentId,
                                                              String parentPK, String childTable,
                                                              String childFK, String database) 
                                                              throws SQLException {
        List<Map<String, Object>> children = new ArrayList<>();
        
        String query = "SELECT * FROM `" + childTable + "` WHERE `" + childFK + "` = ?";
        
        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setString(1, parentId);
            
            try (ResultSet rs = stmt.executeQuery()) {
                ResultSetMetaData metaData = rs.getMetaData();
                int columnCount = metaData.getColumnCount();
                
                while (rs.next()) {
                    Map<String, Object> child = new HashMap<>();
                    
                    for (int i = 1; i <= columnCount; i++) {
                        String columnName = metaData.getColumnName(i);
                        int jdbcType = metaData.getColumnType(i);
                        Object value = rs.getObject(i);
                        
                        Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                            value, jdbcType, columnName
                        );
                        
                        child.put(columnName, convertedValue);
                    }
                    
                    cleanDocumentFromMetadata(child);
                    
                    children.add(child);
                }
            }
        }
        
        return children;
    }
    
   
    private String getChildId(Map<String, Object> childDocument, String childTable, String database) {
        String pkField = cachedPrimaryKeyFields.get(childTable + "." + database);
        
        if (pkField == null) {
            pkField = getAndCachePrimaryKeyField(childTable, database);
        }
        
        if (pkField != null) {
            Object idValue = childDocument.get(pkField);
            if (idValue != null) {
                return idValue.toString();
            }
            
            for (String key : childDocument.keySet()) {
                if (key.equalsIgnoreCase(pkField)) {
                    idValue = childDocument.get(key);
                    if (idValue != null) {
                        return idValue.toString();
                    }
                }
            }
        }
        
        return extractAnyIdValue(childDocument, childTable);
    }

    private String getAndCachePrimaryKeyField(String tableName, String database) {
        try {
            MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
            if (mysqlConfig == null) return null;
            
            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
            try {
                String pkField = DynamicIdFieldDetector.determineIdField(conn, database, tableName);
                
                if (pkField != null) {
                    String cacheKey = tableName + "." + database;
                    cachedPrimaryKeyFields.put(cacheKey, pkField);
                    return pkField;
                }
            } finally {
                if (conn != null) conn.close();
            }
        } catch (Exception e) {
            logger.debug("⚠️ Could not detect PK for {}: {}", tableName, e.getMessage());
        }
        
        return null;
    }

    private String extractAnyIdValue(Map<String, Object> childDocument, String childTable) {
        if (childDocument == null) return "unknown";
        
        for (Map.Entry<String, Object> entry : childDocument.entrySet()) {
            if (entry.getValue() != null) {
                String value = entry.getValue().toString().trim();
                if (!value.isEmpty()) {
                    return value;
                }
            }
        }
        
        return childTable + "_" + System.currentTimeMillis();
    }
    
   
    private void migrateGrandparentWithAllDescendants(String grandparentId, String grandparentTable,
            String parentId, String parentTable, 
            Map<String, Object> parentData,
            Map<String, Relationship> relationships,
            TableCDCConfig config, String database,
            long eventTimestamp) {
        logger.info(" Migrating grandparent {}.{} with ALL descendants (3-level)...", 
                    grandparentTable, grandparentId);

        try {
            Map<String, Object> grandparentData = fetchCompleteParentData(
                grandparentId, grandparentTable, database);

            if (grandparentData == null) {
                logger.warn(" Grandparent {}.{} not found in MySQL", grandparentTable, grandparentId);
                return;
            }

            MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(grandparentTable);
            if (mysqlConfig == null) {
                logger.warn(" No MySQL config for grandparent table: {}", grandparentTable);
                return;
            }

            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

            try {
                Map<String, Object> completeDocument = new HashMap<>();

                completeDocument.putAll(grandparentData);
                completeDocument.put("_type", grandparentTable);

                for (Relationship rel : relationships.values()) {
                    if (rel.getParentTable().equalsIgnoreCase(grandparentTable)) {
                        String childTable = rel.getChildTable();
                        String childFK = rel.getChildForeignKey();
                        String parentPK = rel.getParentPrimaryKey();

                        List<Map<String, Object>> allChildren = fetchAllChildrenForParent(
                            conn, grandparentId, parentPK, childTable, childFK, database);

                        List<Map<String, Object>> activeChildren = new ArrayList<>();
                        for (Map<String, Object> child : allChildren) {
                            String childId = getChildIdFromDocument(child, childTable, database);

                            if (childId != null) {
                                boolean isDeleted = migrationStateTracker.isRowDeleted(database, childTable, childId);

                                if (!isDeleted) {
                                    for (Relationship grandchildRel : relationships.values()) {
                                        if (grandchildRel.getParentTable().equalsIgnoreCase(childTable)) {
                                            String grandchildTable = grandchildRel.getChildTable();
                                            String grandchildFK = grandchildRel.getChildForeignKey();
                                            String childPK = grandchildRel.getParentPrimaryKey();
                                            
                                            String childPkField = DynamicIdFieldDetector.determineIdField(conn, database, childTable);
                                            Object childPkValue = child.get(childPkField);
                                            
                                            if (childPkValue != null) {
                                                List<Map<String, Object>> allGrandchildren = fetchAllChildrenForParent(
                                                    conn, childPkValue.toString(), childPK, 
                                                    grandchildTable, grandchildFK, database);
                                                
                                                List<Map<String, Object>> activeGrandchildren = new ArrayList<>();
                                                for (Map<String, Object> grandchild : allGrandchildren) {
                                                    String grandchildId = getChildIdFromDocument(grandchild, grandchildTable, database);
                                                    
                                                    if (grandchildId != null) {
                                                        boolean isGrandchildDeleted = migrationStateTracker.isRowDeleted(
                                                            database, grandchildTable, grandchildId);
                                                        
                                                        if (!isGrandchildDeleted) {
                                                            activeGrandchildren.add(grandchild);
                                                        } else {
                                                            logger.info("    Excluding deleted grandchild {} from child {}", 
                                                                      grandchildId, childId);
                                                        }
                                                    }
                                                }
                                                
                                                if (!activeGrandchildren.isEmpty()) {
                                                    String grandchildFieldName = grandchildTable.toLowerCase() + "s";
                                                    child.put(grandchildFieldName, activeGrandchildren);
                                                    
                                                    logger.debug("    Added {} {} to child {}", 
                                                                activeGrandchildren.size(), grandchildFieldName, childId);
                                                }
                                            }
                                        }
                                    }

                                    activeChildren.add(child);
                                    logger.debug("   Including child {} in grandparent {}", childId, grandparentId);
                                } else {
                                    logger.info("Excluding deleted child {} from grandparent {}", childId, grandparentId);
                                }
                            }
                        }

                        if (!activeChildren.isEmpty()) {
                            String childFieldName = childTable.toLowerCase() + "s";
                            completeDocument.put(childFieldName, activeChildren);

                            logger.info("    Added {} {} with filtered grandchildren for grandparent {}", 
                                        activeChildren.size(), childFieldName, grandparentId);
                        }
                    }
                }

                
                boolean documentExists = couchbaseSyncService.documentExists(
                    config.getBucket(),
                    config.getScope(),
                    config.getCollection(),
                    grandparentId
                );

                if (!documentExists) {
                   
                    couchbaseSyncService.insertDocument(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        grandparentId,
                        completeDocument
                    );

                    logger.info(" Successfully migrated grandparent {}.{} with ALL filtered descendants", 
                                grandparentTable, grandparentId);
                } else {
                    
                    logger.info(" Grandparent {}.{} already exists - skipping re-insertion", 
                                grandparentTable, grandparentId);

                    
                    logger.info(" Skipping grandparent migration as document already exists in Couchbase");


                }

            } finally {
                if (conn != null) conn.close();
            }

        } catch (Exception e) {
            logger.error(" Error in migrateGrandparentWithAllDescendants for {}.{}: {}", 
                        grandparentTable, grandparentId, e.getMessage(), e);
        }
    }

    
    private void handleChildDelete(String childTable, Map<String, Object> childDocument,
                                   Map<String, Relationship> relationships,
                                   TableCDCConfig config, String database) throws SQLException {
        Relationship parentRel = findParentRelationship(childTable, relationships);
        if (parentRel == null) {
            logger.warn(" No parent relationship found for child table: {}", childTable);
            return;
        }

        String parentTable = parentRel.getParentTable();
        String parentPK = parentRel.getParentPrimaryKey();
        String childFK = parentRel.getChildForeignKey();

        Object parentId = childDocument.get(childFK);
        if (parentId == null) {
            logger.warn(" Could not find foreign key {} in child document for {}", childFK, childTable);
            return;
        }

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(childTable);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for child table: {}", childTable);
            return;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
        
        String childId = null;
        try {
            String childIdField = DynamicIdFieldDetector.determineIdField(conn, database, childTable);
            Object childIdObj = childDocument.get(childIdField);
            if (childIdObj != null) {
                childId = childIdObj.toString();
            }
        } finally {
            if (conn != null) conn.close();
        }

        if (childId == null) {
            logger.warn(" Could not determine child ID for {}", childTable);
            return;
        }

        logger.info(" IMMEDIATE DELETE: Removing child {} from parent {}.{}", 
                    childId, parentTable, parentId);

        conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            Relationship grandparentRel = findParentRelationship(parentTable, relationships);

            if (grandparentRel != null) {
                logger.info(" 3-LEVEL NESTING DETECTED: {} -> {} -> {}", 
                    childTable, parentTable, grandparentRel.getParentTable());

                String grandparentTable = grandparentRel.getParentTable();
                String grandparentPK = grandparentRel.getParentPrimaryKey();
                String parentGrandparentFK = grandparentRel.getChildForeignKey();

                Object grandparentId = null;
                try {
                    String query = "SELECT `" + parentGrandparentFK + "` FROM `" + parentTable + 
                                  "` WHERE `" + parentPK + "` = ?";
                    
                    try (PreparedStatement stmt = conn.prepareStatement(query)) {
                        stmt.setObject(1, parentId);
                        try (ResultSet rs = stmt.executeQuery()) {
                            if (rs.next()) {
                                grandparentId = rs.getObject(1);
                            }
                        }
                    }
                } catch (SQLException e) {
                    logger.warn(" Could not query grandparent ID: {}", e.getMessage());
                }

                if (grandparentId != null) {
                    logger.info(" Removing from grandparent: {}.{}", grandparentTable, grandparentId);
                    
                    couchbaseSyncService.removeGrandchildFromGrandparent(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        grandparentTable,
                        grandparentId.toString(),
                        grandparentPK,
                        parentTable,
                        parentId.toString(),
                        childTable,
                        childDocument,
                        conn,
                        database
                    );

                    logger.info(" IMMEDIATELY REMOVED grandchild {} from {}.{}", 
                              childId, grandparentTable, grandparentId);
                } else {
                    logger.warn(" Could not find grandparent, trying parent removal");
                    couchbaseSyncService.removeChildFromParent(
                        config.getBucket(),
                        config.getScope(),
                        config.getCollection(),
                        parentTable,
                        parentId.toString(),
                        parentPK,
                        childTable,
                        childDocument,
                        conn,
                        database
                    );
                    logger.info(" IMMEDIATELY REMOVED child {} from {}.{}", 
                              childId, parentTable, parentId);
                }
            } else {
                logger.info(" 2-LEVEL NESTING: Removing from parent {}.{}", parentTable, parentId);
                
                couchbaseSyncService.removeChildFromParent(
                    config.getBucket(),
                    config.getScope(),
                    config.getCollection(),
                    parentTable,
                    parentId.toString(),
                    parentPK,
                    childTable,
                    childDocument,
                    conn,
                    database
                );

                logger.info(" IMMEDIATELY REMOVED child {} from {}.{}", 
                          childId, parentTable, parentId);
            }

            migrationStateTracker.markRowDeleted(database, childTable, childId);
            
        } catch (Exception e) {
            logger.error(" FAILED to immediately delete {} from nested document: {}", 
                        childId, e.getMessage(), e);
        } finally {
            if (conn != null) conn.close();
        }
    }
   
    
    
    private void handleStandaloneInsert(String tableName, Map<String, Object> document,
            TableCDCConfig config, String database,
            long eventTimestamp) throws SQLException {
logger.info(" Table {} - inserting with race protection (timestamp: {})", 
tableName, eventTimestamp);

MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
if (mysqlConfig == null) {
logger.warn(" No MySQL config for table: {}", tableName);
return;
}

Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

try {
String documentId = getDocumentIdForTable(document, conn, database, tableName);

if (documentId == null) {
logger.info(" Child table {} - skipping standalone insert, will embed in parent", tableName);
return;
}

cleanDocumentFromMetadata(document);

couchbaseSyncService.smartInsert(
config.getBucket(),
config.getScope(),
config.getCollection(),
documentId,
document,
eventTimestamp
);

logger.info(" Inserted document with race protection: {}", documentId);

} finally {
if (conn != null) conn.close();
}
}

    
    private void handleStandaloneUpdate(String tableName, Map<String, Object> document,
                                       Map<String, Object> changedFields,
                                       TableCDCConfig config, String database) throws SQLException {
        logger.info(" Table {} is PARENT/INDEPENDENT", tableName);

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            String documentId = getDocumentIdForTable(document, conn, database, tableName);

            cleanDocumentFromMetadata(changedFields);

            couchbaseSyncService.partialUpdateDocument(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                documentId,
                changedFields
            );

            logger.info("Partially updated document: {} ({} fields changed)", documentId, changedFields.size());

        } catch (Exception e) {
            logger.error(" Error updating document for {}: {}", tableName, e.getMessage());
        } finally {
            if (conn != null) conn.close();
        }
    }

    
    private void handleStandaloneDelete(String tableName, Map<String, Object> document,
                                       TableCDCConfig config, String database) throws SQLException {
        logger.info(" Table {} is PARENT/INDEPENDENT - deleting document", tableName);

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            String documentId = getDocumentIdForTable(document, conn, database, tableName);

            couchbaseSyncService.deleteDocument(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                documentId
            );

            logger.info(" Deleted document: {}", documentId);

        } finally {
            if (conn != null) conn.close();
        }
    }

 
    
    private String getDocumentIdForTable(Map<String, Object> document, Connection conn, 
            String database, String tableName) throws SQLException {
Map<String, Relationship> relationships = databaseRelationshipsMap.get(database);


if (relationships != null && isChildTable(tableName, relationships)) {
logger.info(" Child table {} detected - will embed in parent", tableName);
return null; 
}

String idField = DynamicIdFieldDetector.determineIdField(conn, database, tableName);
Object idValue = document.get(idField);

if (idValue == null) {
throw new RuntimeException("Could not determine document ID for table: " + tableName);
}

return idValue.toString();
}

    
    private Map<String, Object> convertRowToDocumentViaJDBC(Serializable[] row, String database, String tableName) throws SQLException {
        Map<String, Object> document = new HashMap<>();

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return document;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            List<ColumnMetadata> columnMetadata = getColumnMetadata(conn, database, tableName);
            String pkField = DynamicIdFieldDetector.determineIdField(conn, database, tableName);
            
            Object pkValue = null;
            for (int i = 0; i < row.length && i < columnMetadata.size(); i++) {
                if (columnMetadata.get(i).columnName.equals(pkField)) {
                    pkValue = row[i];
                    break;
                }
            }
            
            if (pkValue == null) {
                throw new SQLException("Cannot find primary key value for table: " + tableName);
            }
            
            String query = "SELECT * FROM `" + tableName + "` WHERE `" + pkField + "` = ?";
            
            try (PreparedStatement stmt = conn.prepareStatement(query)) {
                stmt.setObject(1, pkValue);
                
                try (ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) {
                        ResultSetMetaData metaData = rs.getMetaData();
                        int columnCount = metaData.getColumnCount();
                        
                        for (int i = 1; i <= columnCount; i++) {
                            String columnName = metaData.getColumnName(i);
                            int jdbcType = metaData.getColumnType(i);
                            Object value = rs.getObject(i);
                            
                            Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                                value, jdbcType, columnName
                            );
                            
                            document.put(columnName, convertedValue);
                        }
                        
                        logger.debug(" Queried all data via JDBC for {}.{}", tableName, pkValue);
                    }
                }
            }

        } finally {
            if (conn != null) conn.close();
        }

        return document;
    }

   
    private Map<String, Object> convertRowToDocumentFromBinlog(Serializable[] row, String database, String tableName) throws SQLException {
        Map<String, Object> document = new HashMap<>();

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return document;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            List<ColumnMetadata> columnMetadata = getColumnMetadata(conn, database, tableName);

            for (int i = 0; i < row.length && i < columnMetadata.size(); i++) {
                ColumnMetadata meta = columnMetadata.get(i);
                String columnName = meta.columnName;
                Object value = row[i];
                
                Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                    value, meta.jdbcType, columnName
                );
                
                document.put(columnName, convertedValue);
            }

        } finally {
            if (conn != null) conn.close();
        }

        return document;
    }

    
    private static class ColumnMetadata {
        String columnName;
        int jdbcType;
        String typeName;

        ColumnMetadata(String columnName, int jdbcType, String typeName) {
            this.columnName = columnName;
            this.jdbcType = jdbcType;
            this.typeName = typeName;
        }
    }

   
    private List<ColumnMetadata> getColumnMetadata(Connection conn, String database, String tableName) throws SQLException {
        List<ColumnMetadata> metadata = new ArrayList<>();

        String query = "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE " +
                      "FROM INFORMATION_SCHEMA.COLUMNS " +
                      "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? " +
                      "ORDER BY ORDINAL_POSITION";

        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setString(1, database);
            stmt.setString(2, tableName);

            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String columnName = rs.getString("COLUMN_NAME");
                    String dataType = rs.getString("DATA_TYPE");
                    String columnType = rs.getString("COLUMN_TYPE");
                    
                    int jdbcType = mapMySQLTypeToJDBCType(dataType, columnType);
                    
                    metadata.add(new ColumnMetadata(columnName, jdbcType, dataType));
                }
            }
        }

        return metadata;
    }

    
    private int mapMySQLTypeToJDBCType(String dataType, String columnType) {
        String normalizedType = dataType.toUpperCase();
        
        switch (normalizedType) {
            case "BIT":
                return Types.BIT;
            case "TINYINT":
                return columnType.toLowerCase().contains("unsigned") ? Types.SMALLINT : Types.TINYINT;
            case "SMALLINT":
                return Types.SMALLINT;
            case "MEDIUMINT":
            case "INT":
            case "INTEGER":
                return Types.INTEGER;
            case "BIGINT":
                return Types.BIGINT;
            case "FLOAT":
                return Types.FLOAT;
            case "DOUBLE":
                return Types.DOUBLE;
            case "DECIMAL":
            case "NUMERIC":
                return Types.DECIMAL;
            case "CHAR":
                return Types.CHAR;
            case "VARCHAR":
                return Types.VARCHAR;
            case "TINYTEXT":
            case "TEXT":
            case "MEDIUMTEXT":
            case "LONGTEXT":
                return Types.LONGVARCHAR;
            case "BINARY":
                return Types.BINARY;
            case "VARBINARY":
                return Types.VARBINARY;
            case "TINYBLOB":
            case "BLOB":
            case "MEDIUMBLOB":
            case "LONGBLOB":
                return Types.BLOB;
            case "DATE":
                return Types.DATE;
            case "TIME":
                return Types.TIME;
            case "DATETIME":
            case "TIMESTAMP":
                return Types.TIMESTAMP;
            case "YEAR":
                return Types.DATE;
            case "ENUM":
                return Types.CHAR;
            case "SET":
                return Types.CHAR;
            case "JSON":
                return Types.OTHER;
            default:
                return Types.VARCHAR;
        }
    }

    
    private Map<String, Object> fetchCurrentRowFromMySQL(String database, String tableName, String rowId) {
        try {
            MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
            if (mysqlConfig == null) {
                logger.warn(" No MySQL config for table: {}", tableName);
                return null;
            }
            
            Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);
            
            try {
                String pkField = DynamicIdFieldDetector.determineIdField(conn, database, tableName);
                
                if (pkField == null) {
                    logger.warn(" Cannot determine primary key for {}.{}", database, tableName);
                    return null;
                }
                
                String query = "SELECT * FROM `" + tableName + "` WHERE `" + pkField + "` = ?";
                logger.debug(" Fetching current row from MySQL: {} WHERE {} = {}", query, pkField, rowId);
                
                try (PreparedStatement stmt = conn.prepareStatement(query)) {
                    stmt.setString(1, rowId);
                    
                    try (ResultSet rs = stmt.executeQuery()) {
                        if (rs.next()) {
                            Map<String, Object> currentRow = new HashMap<>();
                            ResultSetMetaData metaData = rs.getMetaData();
                            int columnCount = metaData.getColumnCount();
                            
                            for (int i = 1; i <= columnCount; i++) {
                                String columnName = metaData.getColumnName(i);
                                int jdbcType = metaData.getColumnType(i);
                                Object value = rs.getObject(i);
                                
                                Object convertedValue = MariadbToCouchbaseTypeMapper.convertToCouchbaseType(
                                    value, jdbcType, columnName
                                );
                                
                                currentRow.put(columnName, convertedValue);
                            }
                            
                            cleanDocumentFromMetadata(currentRow);
                            
                            logger.info(" Fetched current row from MySQL for {}.{}", tableName, rowId);
                            return currentRow;
                        } else {
                            logger.warn(" Row not found in MySQL: {}.{}", tableName, rowId);
                        }
                    }
                }
                
            } finally {
                if (conn != null) conn.close();
            }
            
        } catch (Exception e) {
            logger.error(" Error fetching current row from MySQL for {}.{}: {}", 
                        database, tableName, e.getMessage());
        }
        
        return null;
    }


    
  



    
    private void handleStandaloneUpdateWithProtection(String tableName, Map<String, Object> document,
                                                     Map<String, Object> changedFields,
                                                     TableCDCConfig config, String database,
                                                     long eventTimestamp) throws SQLException {
        logger.info(" Table {} - updating with race protection (timestamp: {})", 
            tableName, eventTimestamp);

        MariadbConnectionRequestDTO mysqlConfig = tableToMySQLConfigMap.get(tableName);
        if (mysqlConfig == null) {
            logger.warn(" No MySQL config for table: {}", tableName);
            return;
        }

        Connection conn = mySQLConnectionService.getConnectionForDatabase(mysqlConfig, database);

        try {
            String documentId = getDocumentIdForTable(document, conn, database, tableName);

            cleanDocumentFromMetadata(changedFields);
            
            couchbaseSyncService.updateIfNewer(
                config.getBucket(),
                config.getScope(),
                config.getCollection(),
                documentId,
                changedFields,
                eventTimestamp
            );

            logger.info(" Updated document with race protection: {} ({} fields changed)", 
                documentId, changedFields.size());

        } catch (Exception e) {
            logger.error(" Error updating document for {}: {}", tableName, e.getMessage());
            handleStandaloneUpdate(tableName, document, changedFields, config, database);
        } finally {
            if (conn != null) conn.close();
        }
    }

    
    private void cleanDocumentFromMetadata(Map<String, Object> document) {
        String[] metadataFields = {
            "_migration_timestamp",
            "_lastModified", 
            "_mysqlTimestamp",
            "_version",
            "_migration_status",
            "_sync_timestamp",
            "_created_at",
            "_updated_at",
            "_metadata"
        };
        
        int removedCount = 0;
        for (String field : metadataFields) {
            if (document.containsKey(field)) {
                document.remove(field);
                removedCount++;
                logger.debug(" Removed metadata field: {}", field);
            }
        }
        
        if (removedCount > 0) {
            logger.info(" Cleaned {} metadata field(s) from document", removedCount);
        }
    }
    
    

    

    public void stopCDC(String database, String tableName) {
        String key = database + "." + tableName;

        BinaryLogClient client = activeClients.remove(key);
        if (client != null) {
            try {
                client.disconnect();
                tableCDCConfigs.remove(key);
                tableToMySQLConfigMap.remove(tableName);
                clientTableMaps.remove(key);
                
               
                String jobId = tableJobIds.remove(key);
                if (jobId != null) {
                    Set<String> tablesForJob = jobToTablesMap.get(jobId);
                    if (tablesForJob != null) {
                        tablesForJob.remove(key);
                        if (tablesForJob.isEmpty()) {
                            jobToTablesMap.remove(jobId);
                        }
                    }
                }
                
                logger.info(" CDC stopped: {}", key);
            } catch (Exception e) {
                logger.error(" Error stopping CDC for {}: {}", key, e.getMessage());
            }
        } else {
            logger.warn(" CDC not running for: {}", key);
        }
    }

    

    

    public void stopAllCDC() {
        logger.info(" Stopping all CDC processes...");
        
        List<String> allKeys = new ArrayList<>(activeClients.keySet());
        int stoppedCount = 0;
        
        for (String key : allKeys) {
            try {
                BinaryLogClient client = activeClients.remove(key);
                if (client != null && client.isConnected()) {
                    client.disconnect();
                    stoppedCount++;
                    logger.info(" Stopped CDC: {}", key);
                }
            } catch (Exception e) {
                logger.error(" Error stopping CDC for {}: {}", key, e.getMessage());
            }
        }
        
        tableCDCConfigs.clear();
        tableToMySQLConfigMap.clear();
        databaseRelationshipsMap.clear();
        databaseRootTables.clear();
        clientTableMaps.clear();
        parentMigrationInProgress.clear();
        pendingChildUpdates.clear();
        cachedPrimaryKeyFields.clear();
        tableJobIds.clear();
        cdcInsertCounts.clear();
        cdcUpdateCounts.clear();
        cdcDeleteCounts.clear();
        cdcTotalCounts.clear();
        jobToTablesMap.clear(); 
        
        logger.info(" Stopped {} CDC processes", stoppedCount);
    }
    
   
    public boolean isCDCRunning(String database, String tableName) {
        String key = database + "." + tableName;
        BinaryLogClient client = activeClients.get(key);
        return client != null && client.isConnected();
    }

   
    public Map<String, Object> getCDCStatus(String database, String tableName) {
        Map<String, Object> status = new HashMap<>();
        String key = database + "." + tableName;

        boolean running = isCDCRunning(database, tableName);
        status.put("database", database);
        status.put("tableName", tableName);
        status.put("running", running);

        if (running) {
            TableCDCConfig config = tableCDCConfigs.get(key);
            if (config != null) {
                status.put("bucket", config.getBucket());
                status.put("scope", config.getScope());
                status.put("collection", config.getCollection());
            }
        }

        return status;
    }

   
    public List<String> getActiveCDCProcesses() {
        return new ArrayList<>(activeClients.keySet());
    }

   
    public int getActiveCDCCount() {
        return activeClients.size();
    }
    
    
   

   
 

   
    private void incrementDeleteCount(String database, String tableName, String jobId) {
        logger.info(" incrementDeleteCount called for {}.{}", database, tableName);
        
        String key = getCdcKey(database, tableName);
        cdcDeleteCounts.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
        cdcTotalCounts.computeIfAbsent(key, k -> new AtomicLong(0)).incrementAndGet();
        
        long newCount = cdcDeleteCounts.get(key).get();
        logger.info(" Delete count for {} is now: {}", key, newCount);
        
        sendCdcCountUpdate(database, tableName, jobId);
    }
    
    
  
    
    
    
    

    
    

    private void sendCdcCountUpdate(String database, String tableName, String jobId) {
        String key = getCdcKey(database, tableName);
        
        
        long tableInserts = cdcInsertCounts.getOrDefault(key, new AtomicLong(0)).get();
        long tableUpdates = cdcUpdateCounts.getOrDefault(key, new AtomicLong(0)).get();
        long tableDeletes = cdcDeleteCounts.getOrDefault(key, new AtomicLong(0)).get();
        long tableTotal = tableInserts + tableUpdates + tableDeletes;
        
        
        Map<String, Long> globalCounts = getGlobalCdcCountsForJob(jobId);
        
        logger.info(" PREPARING CDC UPDATE for {}.{}:", database, tableName);
        logger.info("    Table Counts - I:{}, U:{}, D:{}, Total:{}", 
                    tableInserts, tableUpdates, tableDeletes, tableTotal);
        logger.info("    GLOBAL Counts - I:{}, U:{}, D:{}, Total:{}", 
                    globalCounts.get("inserts"), globalCounts.get("updates"), 
                    globalCounts.get("deletes"), globalCounts.get("total"));
        
        
        Map<String, Object> tableUpdate = new HashMap<>();
        tableUpdate.put("type", "CDC_OPERATION_COUNT");
        tableUpdate.put("jobId", jobId);
        tableUpdate.put("database", database);
        tableUpdate.put("table", tableName);
        tableUpdate.put("insertCount", tableInserts);
        tableUpdate.put("updateCount", tableUpdates);
        tableUpdate.put("deleteCount", tableDeletes);
        tableUpdate.put("totalOperations", tableTotal);
        tableUpdate.put("timestamp", Instant.now().toString());
        
        logger.info(" Calling progressService.sendCdcUpdate() for table");
        progressService.sendCdcUpdate(tableUpdate);
        
       
        Map<String, Object> globalUpdate = new HashMap<>();
        globalUpdate.put("type", "CDC_OPERATION_COUNT_GLOBAL");
        globalUpdate.put("jobId", jobId);
        globalUpdate.put("database", database);
        globalUpdate.put("table", "ALL_TABLES"); 
        globalUpdate.put("insertCount", globalCounts.get("inserts"));
        globalUpdate.put("updateCount", globalCounts.get("updates"));
        globalUpdate.put("deleteCount", globalCounts.get("deletes"));
        globalUpdate.put("totalOperations", globalCounts.get("total"));
        globalUpdate.put("timestamp", Instant.now().toString());
        
        logger.info(" Calling progressService.sendCdcUpdate() for GLOBAL counts");
        progressService.sendCdcUpdate(globalUpdate);
        
        logger.info(" CDC COUNTS [{}] - Table Total:{} (I:{} U:{} D:{})", 
                    key, tableTotal, tableInserts, tableUpdates, tableDeletes);
        logger.info(" CDC GLOBAL [{}] - Total:{} (I:{} U:{} D:{})", 
                    jobId, globalCounts.get("total"), globalCounts.get("inserts"), 
                    globalCounts.get("updates"), globalCounts.get("deletes"));
    }
    
   
    public Map<String, Long> getCdcCounts(String database, String tableName) {
        String key = getCdcKey(database, tableName);
        
        Map<String, Long> counts = new HashMap<>();
        counts.put("inserts", cdcInsertCounts.getOrDefault(key, new AtomicLong(0)).get());
        counts.put("updates", cdcUpdateCounts.getOrDefault(key, new AtomicLong(0)).get());
        counts.put("deletes", cdcDeleteCounts.getOrDefault(key, new AtomicLong(0)).get());
        counts.put("total", cdcTotalCounts.getOrDefault(key, new AtomicLong(0)).get()); 
        
        return counts;
    }
    
    
    
    public void resetCdcCounts(String database, String tableName) {
        String key = getCdcKey(database, tableName);
        cdcInsertCounts.remove(key);
        cdcUpdateCounts.remove(key);
        cdcDeleteCounts.remove(key);
        cdcTotalCounts.remove(key); 
        logger.info(" Reset CDC counts for {}", key);
    }
    
  

    
    public void setJobIdForTable(String database, String tableName, String jobId) {
        String key = getCdcKey(database, tableName);
        
        
        resetCdcCounts(database, tableName);
        logger.info(" Reset CDC counts for {} before starting new job {}", key, jobId);
        
        tableJobIds.put(key, jobId);
        
        
        jobToTablesMap.computeIfAbsent(jobId, k -> ConcurrentHashMap.newKeySet()).add(key);
        
        logger.info(" Set job ID {} for table {} (Job now has {} tables)", 
                    jobId, key, jobToTablesMap.get(jobId).size());
    }
    
    
    public Map<String, Long> getGlobalCdcCountsForJob(String jobId) {
        long totalInserts = 0;
        long totalUpdates = 0;
        long totalDeletes = 0;
        
      
        Set<String> tablesForJob = jobToTablesMap.get(jobId);
        
        if (tablesForJob != null) {
            for (String tableKey : tablesForJob) {
                totalInserts += cdcInsertCounts.getOrDefault(tableKey, new AtomicLong(0)).get();
                totalUpdates += cdcUpdateCounts.getOrDefault(tableKey, new AtomicLong(0)).get();
                totalDeletes += cdcDeleteCounts.getOrDefault(tableKey, new AtomicLong(0)).get();
            }
        }
        
        Map<String, Long> globalCounts = new HashMap<>();
        globalCounts.put("inserts", totalInserts);
        globalCounts.put("updates", totalUpdates);
        globalCounts.put("deletes", totalDeletes);
        globalCounts.put("total", totalInserts + totalUpdates + totalDeletes);
        
        return globalCounts;
    }
    
   
    private String extractJobIdFromConfig(String database, String tableName) {
        String key = getCdcKey(database, tableName);
        return tableJobIds.getOrDefault(key, "CDC_" + key); 
    }
    
   
    private String getCdcKey(String database, String tableName) {
        return database + "." + tableName;
    }
    
    
    
    
 
    
    
}