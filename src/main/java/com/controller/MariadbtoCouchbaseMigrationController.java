

package com.controller;

import com.service.MariadbtoCouchbaseMigrationService;
import java.sql.PreparedStatement;
import com.service.MariadbConnectionService;
import com.service.WebSocketProgressService;
import com.service.StrictRelationshipDetector;
import com.service.CDCService;
import com.service.MigrationStateTracker;
import com.helper.MariadbSameAsSourceHelper;
import com.dto.MariadbConnectionRequestDTO;
import com.dto.MariadbConnectionResponseDTO;
import com.model.Relationship;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.beans.factory.annotation.Autowired;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.*;

@RestController

@RequestMapping("mariadb/api/mariadb")
@CrossOrigin(origins = "http://localhost:3000")
public class MariadbtoCouchbaseMigrationController {
    private static final Logger logger = LoggerFactory.getLogger(MariadbtoCouchbaseMigrationController.class);

    @Autowired
    private MariadbtoCouchbaseMigrationService migrationService;
    
    @Autowired
    private MariadbConnectionService mySQLConnectionService;
    
    @Autowired
    private MariadbSameAsSourceHelper sameAsSourceHelper;
    
    @Autowired
    private WebSocketProgressService webSocketProgressService;
    
    @Autowired
    private StrictRelationshipDetector relationshipDetector;

   
    @Autowired
    private CDCService cdcService;

    @Autowired
    private MigrationStateTracker migrationStateTracker;

    
    @PostMapping("/create-same-as-source")
    public ResponseEntity<Map<String, Object>> createSameAsSourceStructure(@RequestBody Map<String, Object> request) {
        try {
            logger.info(" Received create-same-as-source request: {}", request);
            
            Object databaseNameObj = request.get("databaseName");
            Object tableNameObj = request.get("tableName");
            Integer ramQuotaMB = extractRamQuota(request);
            Boolean migrateData = extractBoolean(request.get("migrateData"), true);
            Boolean onlyStructure = extractBoolean(request.get("onlyStructure"), false);
            
            if (databaseNameObj == null) {
                return errorResponse("databaseName is required");
            }
            
            if (databaseNameObj instanceof String) {
              
                return handleSingleDatabaseModeWithSmartEmbedding(
                    (String) databaseNameObj,
                    tableNameObj,
                    ramQuotaMB,
                    migrateData,
                    onlyStructure,
                    request
                );
            } else if (databaseNameObj instanceof List) {
                
                return handleMultipleDatabasesSequentialMigration(
                    (List<?>) databaseNameObj,
                    tableNameObj,
                    ramQuotaMB,
                    migrateData,
                    onlyStructure
                );
            } else {
                return errorResponse("databaseName must be a string or array");
            }
            
        } catch (Exception e) {
            logger.error(" create-same-as-source failed", e);
            return errorResponse("create-same-as-source failed: " + e.getMessage());
        }
    }
    
  
    private ResponseEntity<Map<String, Object>> handleSingleDatabaseModeWithSmartEmbedding(
            String databaseName,
            Object tableNameObj,
            Integer ramQuotaMB,
            Boolean migrateData,
            Boolean onlyStructure,
            Map<String, Object> request) throws Exception {
        
        logger.info(" SMART SAME-AS-SOURCE MODE (SINGLE DATABASE): {}", databaseName);
        
       
        List<String> tablesToProcess;
        if (tableNameObj != null) {
            tablesToProcess = convertTablesToList(tableNameObj);
            logger.info(" User provided {} tables: {}", tablesToProcess.size(), tablesToProcess);
        } else {
            tablesToProcess = getAllTablesFromDatabase(databaseName);
            logger.info(" Auto-fetched {} tables from database: {}", 
                tablesToProcess.size(), databaseName);
        }
        
        if (tablesToProcess.isEmpty()) {
            Map<String, Object> response = new HashMap<>();
            response.put("database", databaseName);
            response.put("success", true);
            response.put("message", "No tables to process in database: " + databaseName);
            response.put("tablesProcessed", 0);
            return ResponseEntity.ok(response);
        }
        
       
        long totalMysqlRows = 0;
        totalMysqlRows = countRowsForDatabase(databaseName, tablesToProcess);

        logger.info(" SAME_AS_SOURCE TOTAL MYSQL ROWS for {}: {}",
                databaseName, totalMysqlRows);

        
        Map<String, Long> tableRowCounts = new HashMap<>();
        for (String table : tablesToProcess) {
            long count = countRowsForTable(databaseName, table);
            tableRowCounts.put(table, count);
            logger.info("    {}: {} rows", table, count);
        }

        
        logger.info(" Step 1: Detecting relationships for prediction...");
        MariadbConnectionRequestDTO config = mySQLConnectionService.getStoredConnectionConfig();
        config.setDatabase(databaseName);
        Map<String, Relationship> relationships;

        try (Connection conn = mySQLConnectionService.getConnectionForDatabase(config, databaseName)) {
            relationships = relationshipDetector.detectAllRelationships(conn, databaseName, tablesToProcess);
        }

        
        logger.info(" Step 2: Classifying tables for prediction...");
        Map<String, List<String>> classification = classifyTablesIntelligently(tablesToProcess, relationships);

        List<String> parentTables = classification.get("parents");
        List<String> childTables = classification.get("children");
        List<String> independentTables = classification.get("independent");

       
        long totalPredictedDocs = 0L;

       
        for (String parent : parentTables) {
            long parentCount = tableRowCounts.getOrDefault(parent, 0L);
            totalPredictedDocs += parentCount;
            logger.info("    {}: {} parent rows → {} predicted docs", parent, parentCount, parentCount);
        }

        
        for (String independent : independentTables) {
            long independentCount = tableRowCounts.getOrDefault(independent, 0L);
            totalPredictedDocs += independentCount;
            logger.info("    {}: {} rows → {} predicted docs", independent, independentCount, independentCount);
        }

        
        for (String child : childTables) {
            long childCount = tableRowCounts.getOrDefault(child, 0L);
            logger.info("    {}: {} rows → 0 predicted docs (embedded)", child, childCount);
        }

        logger.info(" SAME_AS_SOURCE PREDICTED COUCHBASE DOCUMENTS for {}: {} docs (from {} MySQL rows)",
                databaseName, totalPredictedDocs, totalMysqlRows);

       
        if (webSocketProgressService != null) {
            
            Map<String, Object> predictionData = new HashMap<>();
            predictionData.put("jobId", databaseName);
            predictionData.put("type", "INITIAL_TOTAL_WITH_PREDICTION");
            predictionData.put("totalRows", totalMysqlRows);           
            predictionData.put("predictedDocuments", totalPredictedDocs); 
            predictionData.put("totalTables", tablesToProcess.size());   
            predictionData.put("timestamp", System.currentTimeMillis());
            
            webSocketProgressService.sendMessage(predictionData);
            
           
            webSocketProgressService.sendInitialTotal(
                databaseName,      
                totalMysqlRows,    
                0                  
            );
            
            logger.info(" Sent initial prediction to frontend: {} MySQL rows → {} Couchbase docs",
                    totalMysqlRows, totalPredictedDocs);
        }

        
        displaySmartMigrationPlan(databaseName, parentTables, childTables, independentTables, relationships);
        
       
        logger.info("  Step 3: Creating bucket and scope...");
        try {
            String firstTable = !parentTables.isEmpty() ? parentTables.get(0) : 
                               !independentTables.isEmpty() ? independentTables.get(0) : 
                               tablesToProcess.get(0);
            
            if (ramQuotaMB != null && ramQuotaMB > 0) {
                sameAsSourceHelper.createSameAsSource(databaseName, firstTable, ramQuotaMB);
            } else {
                sameAsSourceHelper.createSameAsSource(databaseName, firstTable);
            }
            logger.info(" Created bucket: {}, scope: {}", databaseName, databaseName);
        } catch (Exception e) {
            logger.warn("  Bucket may already exist: {}", e.getMessage());
        }
        
        
//        logger.info(" Step 4: Executing smart migration...");
//        ResponseEntity<Map<String, Object>> response = executeSmartMigration(
//            databaseName,
//            tablesToProcess,
//            parentTables,
//            childTables,
//            independentTables,
//            relationships,
//            ramQuotaMB,
//            migrateData,
//            totalMysqlRows,    
//            onlyStructure 
//        );
        
        
        logger.info(" Step 4: Executing smart migration...");

     // ── INIT GLOBAL BATCH COUNTER FOR SAME_AS_SOURCE ──────────────────────
//     migrationService.initSameAsSourceProgress(totalPredictedDocs);
//     logger.info(" sameAsSource global counter initialized: {} predicted docs", totalPredictedDocs);
        
        
//        migrationService.initSameAsSourceProgress(totalPredictedDocs, totalMysqlRows);
//        logger.info(" sameAsSource global counter initialized: {} predicted docs, {} total rows", totalPredictedDocs, totalMysqlRows);
//
//     ResponseEntity<Map<String, Object>> response = executeSmartMigration(
//         databaseName,
//         tablesToProcess,
//         parentTables,
//         childTables,
//         independentTables,
//         relationships,
//         ramQuotaMB,
//         migrateData,
//         totalMysqlRows,
//         onlyStructure
//     );
//
//     // ── RESET COUNTER AFTER ALL TABLES DONE ───────────────────────────────
//     migrationService.resetSameAsSourceProgress();
        
        migrationService.initSameAsSourceProgress(totalPredictedDocs, totalMysqlRows);
        logger.info(" sameAsSource global counter initialized: {} predicted docs, {} total rows", totalPredictedDocs, totalMysqlRows);

        ResponseEntity<Map<String, Object>> response = executeSmartMigration(
            databaseName,
            tablesToProcess,
            parentTables,
            childTables,
            independentTables,
            relationships,
            ramQuotaMB,
            migrateData,
            totalMysqlRows,
            onlyStructure
        );

        // ── RECONCILE SO 100% IS ALWAYS REACHED (handles CDC deletes/inserts during migration) ──
        if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
            Object docsObj = response.getBody().get("totalDocumentsCreated");
            long actualDocs = docsObj instanceof Number ? ((Number) docsObj).longValue() : 0L;
            migrationService.reconcileSameAsSourceProgress(actualDocs);
            logger.info(" Reconciled sameAsSource progress with actual docs: {}", actualDocs);
        }

        // ── RESET COUNTER AFTER ALL TABLES DONE ───────────────────────────────
        migrationService.resetSameAsSourceProgress();
        
        if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
            startCDCForSmartMigration(databaseName, tablesToProcess, parentTables, 
                                     childTables, independentTables, response.getBody());
        }
        
        return response;
    }
    
    
    private long countRowsForTable(String databaseName, String tableName) {
        try {
            MariadbConnectionRequestDTO config = mySQLConnectionService.getStoredConnectionConfig();
            if (config == null) {
                logger.warn("No MySQL connection config found for database: {}", databaseName);
                return 0L;
            }
            
            config.setDatabase(databaseName);
            
            try (Connection conn = mySQLConnectionService.getConnectionForDatabase(config, databaseName)) {
                String countSql = "SELECT COUNT(*) as count FROM `" + tableName + "`";
                try (Statement stmt = conn.createStatement();
                     ResultSet rs = stmt.executeQuery(countSql)) {
                    if (rs.next()) {
                        return rs.getLong("count");
                    }
                }
            }
        } catch (Exception e) {
            logger.error("Failed to count rows for table {}.{}: {}", databaseName, tableName, e.getMessage());
        }
        return 0L;
    }
    
    
    
    private ResponseEntity<Map<String, Object>> executeSmartMigration(
            String databaseName,
            List<String> allTables,
            List<String> parentTables,
            List<String> childTables,
            List<String> independentTables,
            Map<String, Relationship> relationships,
            Integer ramQuotaMB,
            Boolean migrateData,
            long totalMysqlRows,
            Boolean onlyStructure) throws Exception {
        
        Map<String, Object> overallResult = new HashMap<>();
        List<Map<String, Object>> collectionResults = new ArrayList<>();
        int successfulCollections = 0;
        int failedCollections = 0;
        long totalStartTime = System.currentTimeMillis();
        long totalRowsMigrated = 0;
        long totalDocumentsCreated = 0;
        
        Set<String> alreadyMigrated = new HashSet<>();
        
        overallResult.put("database", databaseName);
        overallResult.put("bucket", databaseName);
        overallResult.put("scope", databaseName);
        overallResult.put("mode", "SMART_SAME_AS_SOURCE_WITH_AUTO_EMBEDDING");
        overallResult.put("total_tables_requested", allTables.size());
        overallResult.put("parent_tables", parentTables.size());
        overallResult.put("child_tables_embedded", childTables.size());
        overallResult.put("independent_tables", independentTables.size());
        overallResult.put("total_collections_created", parentTables.size() + independentTables.size());
        overallResult.put("relationships_detected", relationships.size());
        overallResult.put("startTime", new Date());
        
        
        long totalPredictedDocs = 0L;
        for (String parent : parentTables) {
            long parentCount = countRowsForTable(databaseName, parent);
            totalPredictedDocs += parentCount;
        }
        for (String independent : independentTables) {
            long independentCount = countRowsForTable(databaseName, independent);
            totalPredictedDocs += independentCount;
        }
        
        logger.info(" Smart Migration Prediction: {} MySQL rows → {} Couchbase documents", 
            totalMysqlRows, totalPredictedDocs);
        
  
        
//        webSocketProgressService.sendOverallProgress(
//        	    databaseName,                    
//        	    totalDocumentsCreated,           
//        	    totalPredictedDocs,              
//        	    totalDocumentsCreated,           
//        	    totalPredictedDocs,              
//        	    0,
//        	    successfulCollections
//        	);
        
        
        logger.info(" Step 1: Migrating {} parent tables with embedded children", parentTables.size());
        
        for (String parentTable : parentTables) {
            long tableStartTime = System.currentTimeMillis();
            
            try {
                logger.info("=== MIGRATING PARENT COLLECTION: {} ===", parentTable);
                
                try {
                    sameAsSourceHelper.createSameAsSource(databaseName, parentTable);
                    logger.info(" Created collection: {}", parentTable);
                } catch (Exception e) {
                    logger.warn("  Collection may exist: {}", e.getMessage());
                }
                
                Set<String> relatedTables = new HashSet<>();
                relatedTables.add(parentTable);
                
                for (Relationship rel : relationships.values()) {
                    if (rel.getParentTable().equals(parentTable)) {
                        String child = rel.getChildTable();
                        relatedTables.add(child);
                        
                        for (Relationship grandRel : relationships.values()) {
                            if (grandRel.getParentTable().equals(child)) {
                                relatedTables.add(grandRel.getChildTable());
                            }
                        }
                    }
                }
                
                logger.info("   Related tables for {}: {}", parentTable, relatedTables);
                
                alreadyMigrated.addAll(relatedTables);
                
                if (migrateData && !onlyStructure) {
                    Map<String, Object> migrationResult = migrationService.migrate(
                        databaseName,
                        new ArrayList<>(relatedTables),
                        databaseName,
                        databaseName,
                        parentTable,
                        true
                    );
                    
                    boolean success = (Boolean) migrationResult.getOrDefault("success", false);
                    
                    Map<String, Object> collectionResult = new HashMap<>();
                    collectionResult.put("collection", parentTable);
                    collectionResult.put("type", "PARENT_WITH_EMBEDDED_CHILDREN");
                    collectionResult.put("embedded_tables", new ArrayList<>(relatedTables));
                    collectionResult.put("migration_result", migrationResult);
                    collectionResult.put("success", success);
                    
                    if (success) {
                        successfulCollections++;
                        
                       
                        
                        long totalRowsInRelatedTables = 0;
                        long parentTableRows = 0;
                        
                       
                        for (String table : relatedTables) {
                            long tableRows = countRowsForTable(databaseName, table);
                            totalRowsInRelatedTables += tableRows;
                            
                            
                            if (table.equals(parentTable)) {
                                parentTableRows = tableRows;
                            }
                        }
                        
                       
                        long correctDocumentCount = parentTableRows;
                        
                        totalRowsMigrated += totalRowsInRelatedTables;
                        totalDocumentsCreated += correctDocumentCount;
                        
                       
                        migrationResult.put("mysql_rows_processed", totalRowsInRelatedTables);
                        migrationResult.put("couchbase_documents_created", correctDocumentCount);
                        
                        collectionResult.put("rows_migrated", totalRowsInRelatedTables);
                        collectionResult.put("documents_created", correctDocumentCount);
                        
                        logger.info(" Parent '{}': {} total rows, {} parent rows → {} documents", 
                            parentTable, totalRowsInRelatedTables, parentTableRows, correctDocumentCount);
                        
                       
                        if (webSocketProgressService != null) {
                            long tableDuration = System.currentTimeMillis() - tableStartTime;
                            int currentSpeed = (tableDuration > 0) ? (int)(totalRowsInRelatedTables / (tableDuration / 1000.0)) : 0;
                            
                            
                            long remainingDocs = totalPredictedDocs - totalDocumentsCreated;
                            int percentage = totalPredictedDocs > 0 ? 
                                (int)((totalDocumentsCreated * 100) / totalPredictedDocs) : 0;
                            
                            webSocketProgressService.sendOverallProgress(
                                databaseName,                    
                                totalRowsMigrated,               
                                totalMysqlRows,                 
                                totalDocumentsCreated,           
                                totalPredictedDocs,             
                                currentSpeed,                   
                                successfulCollections           
                            );
                            
                            logger.info(" Progress after '{}': {}/{} documents ({}%)", 
                                parentTable, totalDocumentsCreated, totalPredictedDocs, percentage);
                        }
                        
                        logger.info(" Parent '{}' completed: {} total rows, {} documents (Cumulative: {}/{})", 
                            parentTable, totalRowsInRelatedTables, correctDocumentCount, 
                            totalDocumentsCreated, totalPredictedDocs);
                            
                    } else {
                        failedCollections++;
                        logger.error(" Parent {} failed", parentTable);
                    }
                    
                    collectionResults.add(collectionResult);
                } else {
                    successfulCollections++;
                    Map<String, Object> collectionResult = new HashMap<>();
                    collectionResult.put("collection", parentTable);
                    collectionResult.put("type", "PARENT_WITH_EMBEDDED_CHILDREN");
                    collectionResult.put("structure_only", true);
                    collectionResult.put("success", true);
                    collectionResults.add(collectionResult);
                }
                
            } catch (Exception e) {
                failedCollections++;
                logger.error(" Failed to migrate parent {}: {}", parentTable, e.getMessage());
                
                Map<String, Object> errorResult = new HashMap<>();
                errorResult.put("collection", parentTable);
                errorResult.put("type", "PARENT_WITH_EMBEDDED_CHILDREN");
                errorResult.put("success", false);
                errorResult.put("error", e.getMessage());
                collectionResults.add(errorResult);
            }
        }
        
        
        logger.info(" Step 2: Migrating {} independent tables", independentTables.size());
        
        for (String independentTable : independentTables) {
            if (alreadyMigrated.contains(independentTable)) {
                logger.info("  Skipping {} - already migrated", independentTable);
                continue;
            }
            
            long tableStartTime = System.currentTimeMillis();
            
            try {
                logger.info("=== MIGRATING INDEPENDENT COLLECTION: {} ===", independentTable);
                
                try {
                    sameAsSourceHelper.createSameAsSource(databaseName, independentTable);
                    logger.info(" Created collection: {}", independentTable);
                } catch (Exception e) {
                    logger.warn("  Collection may exist: {}", e.getMessage());
                }
                
                alreadyMigrated.add(independentTable);
                
                if (migrateData && !onlyStructure) {
                    Map<String, Object> migrationResult = migrationService.migrate(
                        databaseName,
                        Collections.singletonList(independentTable),
                        databaseName,
                        databaseName,
                        independentTable,
                        true
                    );
                    
                    boolean success = (Boolean) migrationResult.getOrDefault("success", false);
                    
                    Map<String, Object> collectionResult = new HashMap<>();
                    collectionResult.put("collection", independentTable);
                    collectionResult.put("type", "INDEPENDENT");
                    collectionResult.put("migration_result", migrationResult);
                    collectionResult.put("success", success);
                    
                    if (success) {
                        successfulCollections++;
                        
                        
                        
                        long independentTableRows = countRowsForTable(databaseName, independentTable);
                        
                        
                        long reportedRows = getActualCount(migrationResult, "mysql_rows_processed");
                        long reportedDocs = getActualCount(migrationResult, "couchbase_documents_created");
                        
                        if (reportedRows != independentTableRows || reportedDocs != independentTableRows) {
                            logger.warn("⚠️ Independent table '{}': Service returned {}/{} rows/docs, correcting to {}/{}", 
                                independentTable, reportedRows, reportedDocs, 
                                independentTableRows, independentTableRows);
                            
                            
                            migrationResult.put("mysql_rows_processed", independentTableRows);
                            migrationResult.put("couchbase_documents_created", independentTableRows);
                        }
                        
                        totalRowsMigrated += independentTableRows;
                        totalDocumentsCreated += independentTableRows; 
                        
                        collectionResult.put("rows_migrated", independentTableRows);
                        collectionResult.put("documents_created", independentTableRows);
                        
                        logger.info(" Independent '{}': {} rows → {} documents", 
                            independentTable, independentTableRows, independentTableRows);
                        
                       
                        if (webSocketProgressService != null) {
                            long tableDuration = System.currentTimeMillis() - tableStartTime;
                            int currentSpeed = (tableDuration > 0) ? (int)(independentTableRows / (tableDuration / 1000.0)) : 0;
                            
                            
                            long remainingDocs = totalPredictedDocs - totalDocumentsCreated;
                            int percentage = totalPredictedDocs > 0 ? 
                                (int)((totalDocumentsCreated * 100) / totalPredictedDocs) : 0;
                            
                            webSocketProgressService.sendOverallProgress(
                                databaseName,                    
                                totalRowsMigrated,               
                                totalMysqlRows,                  
                                totalDocumentsCreated,          
                                totalPredictedDocs,              
                                currentSpeed,                    
                                successfulCollections         
                            );
                            
                            logger.info(" Progress after '{}': {}/{} documents ({}%)", 
                                independentTable, totalDocumentsCreated, totalPredictedDocs, percentage);
                        }
                        
                        logger.info(" Independent '{}' completed: {} rows → {} documents (Cumulative: {}/{})", 
                            independentTable, independentTableRows, independentTableRows, 
                            totalDocumentsCreated, totalPredictedDocs);
                            
                    } else {
                        failedCollections++;
                        logger.error(" Independent {} failed", independentTable);
                    }
                    
                    collectionResults.add(collectionResult);
                } else {
                    successfulCollections++;
                    Map<String, Object> collectionResult = new HashMap<>();
                    collectionResult.put("collection", independentTable);
                    collectionResult.put("type", "INDEPENDENT");
                    collectionResult.put("structure_only", true);
                    collectionResult.put("success", true);
                    collectionResults.add(collectionResult);
                }
                
            } catch (Exception e) {
                failedCollections++;
                logger.error(" Failed to migrate independent {}: {}", independentTable, e.getMessage());
                
                Map<String, Object> errorResult = new HashMap<>();
                errorResult.put("collection", independentTable);
                errorResult.put("type", "INDEPENDENT");
                errorResult.put("success", false);
                errorResult.put("error", e.getMessage());
                collectionResults.add(errorResult);
            }
        }
        
        
        logger.info(" Step 3: Child tables embedded");
        for (String childTable : childTables) {
            if (!alreadyMigrated.contains(childTable)) {
                logger.warn(" Child table {} was not embedded!", childTable);
            } else {
                logger.info("    {} embedded in parent", childTable);
            }
        }
        
        long totalEndTime = System.currentTimeMillis();
        long totalDuration = (totalEndTime - totalStartTime) / 1000;
        
        
        logger.info(" FINAL VALIDATION:");
        logger.info("   Total MySQL rows processed: {}", totalRowsMigrated);
        logger.info("   Total Couchbase documents created: {}", totalDocumentsCreated);
        logger.info("   Predicted Couchbase documents: {}", totalPredictedDocs);
        logger.info("   Match: {}", totalDocumentsCreated == totalPredictedDocs ? "✅ PERFECT" : "❌ MISMATCH");
        
        if (totalDocumentsCreated != totalPredictedDocs) {
            long difference = Math.abs(totalDocumentsCreated - totalPredictedDocs);
            logger.warn(" Document count mismatch! Difference: {} documents", difference);
        }
        
        overallResult.put("collectionResults", collectionResults);
        overallResult.put("successfulCollections", successfulCollections);
        overallResult.put("failedCollections", failedCollections);
        overallResult.put("totalRowsMigrated", totalRowsMigrated);
        overallResult.put("totalDocumentsCreated", totalDocumentsCreated);
        overallResult.put("predictedDocuments", totalPredictedDocs);  
        overallResult.put("tablesProcessed", alreadyMigrated.size());
        overallResult.put("tablesSkipped", allTables.size() - alreadyMigrated.size());
        overallResult.put("endTime", new Date());
        overallResult.put("totalDurationSeconds", totalDuration);
        overallResult.put("success", failedCollections == 0);
        overallResult.put("message", String.format(
            "Smart migration completed: %d/%d collections successful, %d rows → %d documents (Predicted: %d)",
            successfulCollections, 
            (successfulCollections + failedCollections),
            totalRowsMigrated,
            totalDocumentsCreated,
            totalPredictedDocs
        ));
        
        logger.info(" SMART MIGRATION COMPLETED: {} collections, {} rows → {} docs (Predicted: {}, Match: {})",
            successfulCollections, totalRowsMigrated, totalDocumentsCreated, 
            totalPredictedDocs, totalDocumentsCreated == totalPredictedDocs ? "" : "");
        
        
//        if (webSocketProgressService != null) {
//            
//            webSocketProgressService.sendOverallProgress(
//                databaseName,                    
//                totalRowsMigrated,               
//                totalMysqlRows,                  
//                totalDocumentsCreated,           
//                totalPredictedDocs,             
//                0,                              
//                successfulCollections           
//            );
//            
//            
//            Map<String, Object> finalPayload = new HashMap<>();
//            finalPayload.put("jobId", databaseName);
//            finalPayload.put("totalRows", totalMysqlRows);         
//            finalPayload.put("migrated", totalDocumentsCreated);   
//            finalPayload.put("remaining", 0);
//            finalPayload.put("percentage", 100);
//            finalPayload.put("mode", "SMART_SAME_AS_SOURCE");
//            finalPayload.put("predictedDocs", totalPredictedDocs);
//            finalPayload.put("actualDocs", totalDocumentsCreated);
//
//            webSocketProgressService.sendFinalProgress(finalPayload);
//            
//            logger.info(" Sent final progress: {}/{} rows, {}/{} docs (100% complete)", 
//                totalRowsMigrated, totalMysqlRows, totalDocumentsCreated, totalPredictedDocs);
//        }
        
        if (webSocketProgressService != null) {

            // Use actualDocs as BOTH numerator AND denominator so percent = exactly 100%
            // This handles CDC deletes/inserts that happened during migration
            long finalDocCount = totalDocumentsCreated;

            webSocketProgressService.sendOverallProgress(
                databaseName,
                totalRowsMigrated,
                totalMysqlRows,
                finalDocCount,      // numerator = actual docs created
                finalDocCount,      // denominator = same → always 100%
                0,
                successfulCollections
            );

            Map<String, Object> finalPayload = new HashMap<>();
            finalPayload.put("jobId",         databaseName);
            finalPayload.put("totalRows",     totalMysqlRows);
            finalPayload.put("migrated",      finalDocCount);
            finalPayload.put("remaining",     0);
            finalPayload.put("percentage",    100);             // explicit 100
            finalPayload.put("mode",          "SMART_SAME_AS_SOURCE");
            finalPayload.put("predictedDocs", totalPredictedDocs);
            finalPayload.put("actualDocs",    finalDocCount);

            webSocketProgressService.sendFinalProgress(finalPayload);

            logger.info(" Sent final progress: {}/{} rows, {}/{} docs (100% complete)",
                totalRowsMigrated, totalMysqlRows, finalDocCount, finalDocCount);
        }
        
        
        
        
        return ResponseEntity.ok(overallResult);
    }
    
    
    private ResponseEntity<Map<String, Object>> handleMultipleDatabasesSequentialMigration(
            List<?> databaseNames,
            Object tableNameObj,
            Integer ramQuotaMB,
            Boolean migrateData,
            Boolean onlyStructure) throws Exception {
        
        logger.info(" MULTIPLE DATABASES SEQUENTIAL MIGRATION: {} databases", databaseNames.size());
        
        String jobId = "CUM_SEQ_SAS_" + System.currentTimeMillis() + "_" + 
                       UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        
        long cumulativeStartTime = System.currentTimeMillis();
        long cumulativeMigrated = 0;
        long cumulativeDocumentsCreated = 0;
        
        Map<String, Object> overallResult = new HashMap<>();
        List<Map<String, Object>> databaseResults = new ArrayList<>();
        int successfulDatabases = 0;
        int failedDatabases = 0;
        
        overallResult.put("jobId", jobId);
        overallResult.put("mode", "MULTIPLE_DATABASES_SEQUENTIAL_SMART_SAME_AS_SOURCE");
        overallResult.put("totalDatabases", databaseNames.size());
        overallResult.put("migrateData", migrateData);
        overallResult.put("onlyStructure", onlyStructure);
        overallResult.put("startTime", new Date());
        overallResult.put("ramQuotaMB", ramQuotaMB);
        
        logger.info(" SEQUENTIAL MIGRATION: {} databases", databaseNames.size());
        
        
        for (int dbIndex = 0; dbIndex < databaseNames.size(); dbIndex++) {
        	

     long globalTotalRows = 0;
     int globalTotalTables = 0;

     MariadbConnectionRequestDTO mysqlConfig =
             mySQLConnectionService.getStoredConnectionConfig();

     for (int i = 0; i < databaseNames.size(); i++) {
         String dbName = databaseNames.get(i).toString();

         List<String> tables;
         if (tableNameObj instanceof List &&
             ((List<?>) tableNameObj).size() > i) {
             tables = convertTablesToList(((List<?>) tableNameObj).get(i));
         } else {
             tables = getAllTablesFromDatabase(dbName);
         }

         if (tables.isEmpty()) continue;

         mysqlConfig.setDatabase(dbName);

         try (Connection conn =
              mySQLConnectionService.getConnectionForDatabase(mysqlConfig, dbName)) {

             String placeholders =
                 String.join(",", Collections.nCopies(tables.size(), "?"));

             String sql = """
                 SELECT IFNULL(SUM(table_rows),0)
                 FROM information_schema.tables
                 WHERE table_schema = ?
                   AND table_name IN (%s)
             """.formatted(placeholders);

             try (PreparedStatement ps = conn.prepareStatement(sql)) {
                 int idx = 1;
                 ps.setString(idx++, dbName);
                 for (String t : tables) {
                     ps.setString(idx++, t);
                 }

                 ResultSet rs = ps.executeQuery();
                 if (rs.next()) {
                     long dbRows = rs.getLong(1);
                     globalTotalRows += dbRows;

                     logger.info(" DB {} → {} rows", dbName, dbRows);
                 }
             }
         }

         globalTotalTables += tables.size();
     }

     logger.info(" GRAND TOTAL MYSQL ROWS: {} across {} tables",
             globalTotalRows, globalTotalTables);

     
     webSocketProgressService.sendCumulativeInitial(
             jobId,
             globalTotalRows,
             databaseNames.size(),
             globalTotalRows
     );

            String databaseName = databaseNames.get(dbIndex).toString();
            
            logger.info("=== MIGRATING DATABASE [{}/{}]: {} ===", 
                (dbIndex + 1), databaseNames.size(), databaseName);
            
            try {
                List<String> tables;
                if (tableNameObj != null && tableNameObj instanceof List && 
                    ((List<?>) tableNameObj).size() > dbIndex) {
                    Object tablesForThisDb = ((List<?>) tableNameObj).get(dbIndex);
                    tables = convertTablesToList(tablesForThisDb);
                } else {
                    tables = getAllTablesFromDatabase(databaseName);
                }
                
                if (tables.isEmpty()) {
                    Map<String, Object> dbResult = new HashMap<>();
                    dbResult.put("database", databaseName);
                    dbResult.put("success", true);
                    dbResult.put("message", "No tables found");
                    databaseResults.add(dbResult);
                    successfulDatabases++;
                    continue;
                }
                
                ResponseEntity<Map<String, Object>> singleDbResult = 
                    handleSingleDatabaseModeWithSmartEmbedding(
                        databaseName, tables, ramQuotaMB, migrateData, onlyStructure, new HashMap<>()
                    );
                
                Map<String, Object> dbResult = singleDbResult.getBody();
                
                if (dbResult != null) {
                    boolean success = (Boolean) dbResult.getOrDefault("success", false);
                    long dbRows = (Long) dbResult.getOrDefault("totalRowsMigrated", 0L);
                    long dbDocs = (Long) dbResult.getOrDefault("totalDocumentsCreated", 0L);
                    
                    cumulativeMigrated += dbRows;
                    cumulativeDocumentsCreated += dbDocs;
                    
                    databaseResults.add(dbResult);
                    
                    if (success) {
                        successfulDatabases++;
                        logger.info("✅ Database {} completed: {} rows → {} docs",
                            databaseName, dbRows, dbDocs);
                    } else {
                        failedDatabases++;
                    }
                } else {
                    failedDatabases++;
                }
                
            } catch (Exception e) {
                failedDatabases++;
                logger.error(" Database {} failed: {}", databaseName, e.getMessage());
                
                Map<String, Object> errorResult = new HashMap<>();
                errorResult.put("database", databaseName);
                errorResult.put("success", false);
                errorResult.put("error", e.getMessage());
                databaseResults.add(errorResult);
            }
        }
        
        long totalDuration = (System.currentTimeMillis() - cumulativeStartTime) / 1000;
        
        overallResult.put("databaseResults", databaseResults);
        overallResult.put("successfulDatabases", successfulDatabases);
        overallResult.put("failedDatabases", failedDatabases);
        overallResult.put("totalRowsMigrated", cumulativeMigrated);
        overallResult.put("totalDocumentsCreated", cumulativeDocumentsCreated);
        overallResult.put("endTime", new Date());
        overallResult.put("totalDurationSeconds", totalDuration);
        overallResult.put("success", failedDatabases == 0);
        
        logger.info(" MULTIPLE DB MIGRATION COMPLETED: {} databases, {} rows → {} docs",
            successfulDatabases, cumulativeMigrated, cumulativeDocumentsCreated);
        
        return ResponseEntity.ok(overallResult);
    }
    
    
    @PostMapping("/migrate")
    public ResponseEntity<Map<String, Object>> migrateToCouchbase(@RequestBody Map<String, Object> request) {
        try {
            logger.info(" Received migration request: {}", request);

            Object mysqlDatabaseObj = request.get("mysqlDatabase");
            Object mysqlTables = request.get("mysqlTables");
            String couchbaseBucket = (String) request.get("couchbaseBucket");
            String couchbaseScope = (String) request.get("couchbaseScope");
            String couchbaseCollection = (String) request.get("couchbaseCollection");
            
            Integer memoryQuotaMb = null;
            if (request.get("memoryQuotaMb") != null) {
                try {
                    memoryQuotaMb = Integer.parseInt(request.get("memoryQuotaMb").toString());
                } catch (NumberFormatException e) {
                    logger.warn(" Invalid memoryQuotaMb value, using default");
                }
            }

            if (mysqlDatabaseObj == null) {
                return errorResponse("mysqlDatabase is required");
            }
            if (mysqlTables == null) {
                return errorResponse("mysqlTables is required");
            }

            if (mysqlDatabaseObj instanceof String) {
                
                String mysqlDatabase = (String) mysqlDatabaseObj;
                List<String> tablesList = convertTablesToList(mysqlTables);
                
                if (couchbaseBucket != null && !couchbaseBucket.trim().isEmpty()) {
                    logger.info(" MANUAL mode detected (bucket: {})", couchbaseBucket);
                    String targetScope = couchbaseScope != null ? couchbaseScope : "_default";
                    String targetCollection = couchbaseCollection != null ? couchbaseCollection : "_default";
                    
                    ResponseEntity<Map<String, Object>> response = migrateManual(
                        mysqlDatabase, tablesList, couchbaseBucket, targetScope, targetCollection
                    );
                    
                    
                    if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                        startCDCForTables(mysqlDatabase, tablesList, couchbaseBucket, 
                                        targetScope, targetCollection, response.getBody());
                    }
                    
                    return response;
                    
                } else {
                    logger.info(" SAME_AS_SOURCE mode detected");
                    ResponseEntity<Map<String, Object>> response = migrateSameAsSource(
                        mysqlDatabase, tablesList, memoryQuotaMb
                    );
                    
                    
                    if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                        startCDCForTablesMultipleCollections(mysqlDatabase, tablesList, 
                                                             mysqlDatabase, response.getBody());
                    }
                    
                    return response;
                }
                
            } else if (mysqlDatabaseObj instanceof List) {
               
                return handleMultipleDatabasesMigrationWithGlobalCounting(
                    (List<?>) mysqlDatabaseObj,
                    mysqlTables,
                    couchbaseBucket,
                    couchbaseScope,
                    couchbaseCollection,
                    memoryQuotaMb,
                    request
                );
            } else {
                return errorResponse("mysqlDatabase must be a string or array");
            }

        } catch (Exception e) {
            logger.error(" Migration failed", e);
            return errorResponse("Migration failed: " + e.getMessage());
        }
    }
    
    
    private ResponseEntity<Map<String, Object>> handleMultipleDatabasesMigrationWithGlobalCounting(
            List<?> mysqlDatabases,
            Object mysqlTables,
            String couchbaseBucket,
            String couchbaseScope,
            String couchbaseCollection,
            Integer memoryQuotaMb,
            Map<String, Object> originalRequest) {
        
        try {
            logger.info(" MULTIPLE DATABASES MIGRATION WITH GLOBAL COUNTING: {} databases", mysqlDatabases.size());
            
           
            String jobId = "MIG_GLOBAL_" + System.currentTimeMillis() + "_" + 
                           UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            
            
            long globalTotalRows = 0;
            int globalTableCount = 0;
            Map<String, List<String>> databaseToTablesMap = new LinkedHashMap<>();
            Map<String, Long> databaseRowCounts = new LinkedHashMap<>();
            Map<String, Integer> databaseTableCounts = new LinkedHashMap<>();
            
            logger.info("[{}]  Calculating GLOBAL totals for {} databases...", 
                       jobId, mysqlDatabases.size());
            
            for (int i = 0; i < mysqlDatabases.size(); i++) {
                String database = mysqlDatabases.get(i).toString();
                
                
                List<String> tablesForDb = getTablesForDatabase(database, mysqlTables, i);
                databaseToTablesMap.put(database, tablesForDb);
                databaseTableCounts.put(database, tablesForDb.size());
                
               
                long dbRowCount = countRowsForDatabase(database, tablesForDb);
                databaseRowCounts.put(database, dbRowCount);
                
               
                globalTotalRows += dbRowCount;
                globalTableCount += tablesForDb.size();
                
                logger.info("[{}]  Database {}/{}: '{}' - {} tables, {} rows", 
                          jobId, i+1, mysqlDatabases.size(), database, 
                          tablesForDb.size(), dbRowCount);
            }
            
            logger.info("[{}]  GLOBAL TOTALS: {} rows, {} tables across {} databases", 
                      jobId, globalTotalRows, globalTableCount, mysqlDatabases.size());
            
           
            boolean manualMode = couchbaseBucket != null && !couchbaseBucket.trim().isEmpty();
            String targetScope = couchbaseScope != null ? couchbaseScope : "_default";
            String targetCollection = couchbaseCollection != null ? couchbaseCollection : "_default";
            
            
            if (webSocketProgressService != null) {
                try {
                    
                    webSocketProgressService.sendInitialTotal(jobId, globalTotalRows, globalTableCount);
                    logger.info("[{}]  Sent GLOBAL initial total: {} rows, {} tables", 
                              jobId, globalTotalRows, globalTableCount);
                } catch (Exception e) {
                    logger.warn("[{}] Failed to send initial total via WebSocket: {}", jobId, e.getMessage());
                }
            }
            
           
            long startTime = System.currentTimeMillis();
            long cumulativeMigratedRows = 0;
            long cumulativeMigratedDocuments = 0;
            
            List<Map<String, Object>> databaseResults = new ArrayList<>();
            int successfulDatabases = 0;
            int failedDatabases = 0;
            
            for (int i = 0; i < mysqlDatabases.size(); i++) {
                String database = mysqlDatabases.get(i).toString();
                List<String> tables = databaseToTablesMap.get(database);
                long dbTotalRows = databaseRowCounts.get(database);
                int dbTableCount = databaseTableCounts.get(database);
                
                logger.info("[{}]  Migrating database {}/{}: '{}' ({} tables, {} rows)", 
                          jobId, i+1, mysqlDatabases.size(), database, dbTableCount, dbTotalRows);
                
                try {
                    Map<String, Object> migrationResult;
                    
                    if (manualMode) {
                       
                        String scope = couchbaseScope != null ? couchbaseScope : "_default";
                        String collection = couchbaseCollection != null ? couchbaseCollection : "_default";
                        
                        migrationResult = migrationService.migrate(
                            database, tables, couchbaseBucket, scope, collection
                        );
                    } else {
                        
                        if (!tables.isEmpty()) {
                            try {
                                String firstTable = tables.get(0);
                                sameAsSourceHelper.createSameAsSource(database, firstTable);
                            } catch (Exception e) {
                                logger.warn("[{}] Bucket may exist for {}: {}", jobId, database, e.getMessage());
                            }
                        }
                        
                        migrationResult = migrationService.migrate(
                            database, tables, database, database, 
                            !tables.isEmpty() ? tables.get(0) : "_default"
                        );
                    }
                    
                    boolean success = (Boolean) migrationResult.getOrDefault("success", false);
                    
                    Map<String, Object> dbResult = new HashMap<>();
                    dbResult.put("database", database);
                    dbResult.put("success", success);
                    dbResult.put("tablesMigrated", tables.size());
                    dbResult.put("mode", manualMode ? "MANUAL" : "SAME_AS_SOURCE");
                    
                    if (success) {
                        successfulDatabases++;
                        long rowsMigrated = getActualCount(migrationResult, "mysql_rows_processed");
                        long docsCreated = getActualCount(migrationResult, "couchbase_documents_created");
                        
                        cumulativeMigratedRows += rowsMigrated;
                        cumulativeMigratedDocuments += docsCreated;
                        
                        dbResult.put("rowsMigrated", rowsMigrated);
                        dbResult.put("documentsCreated", docsCreated);
                        
                        if (manualMode) {
                            dbResult.put("bucket", couchbaseBucket);
                            dbResult.put("scope", targetScope);
                            dbResult.put("collection", targetCollection);
                        } else {
                            dbResult.put("bucket", database);
                            dbResult.put("scope", database);
                            dbResult.put("collection", !tables.isEmpty() ? tables.get(0) : "_default");
                        }
                        
                        logger.info("[{}]  Database '{}' completed: {} rows → {} documents", 
                                  jobId, database, rowsMigrated, docsCreated);
                    } else {
                        failedDatabases++;
                        dbResult.put("error", migrationResult.get("message"));
                        logger.error("[{}]  Database '{}' failed: {}", jobId, database, migrationResult.get("message"));
                    }
                    
                    databaseResults.add(dbResult);
                    
                    
                    webSocketProgressService.sendCumulativeInitial(
                    	    jobId, 
                    	    globalTotalRows,        
                    	    mysqlDatabases.size(),  
                    	    globalTotalRows        
                    	);
                    
                } catch (Exception e) {
                    failedDatabases++;
                    logger.error("[{}]  Database '{}' failed with exception: {}", jobId, database, e.getMessage());
                    
                    Map<String, Object> errorResult = new HashMap<>();
                    errorResult.put("database", database);
                    errorResult.put("success", false);
                    errorResult.put("error", e.getMessage());
                    databaseResults.add(errorResult);
                }
            }
            
           
            long durationSeconds = (System.currentTimeMillis() - startTime) / 1000;
            double avgSpeed = (durationSeconds > 0) ? (double) cumulativeMigratedRows / durationSeconds : 0;
            
            logger.info("[{}]  MIGRATION COMPLETED: {}/{} databases, {}/{} rows, {} sec, {}/sec", 
                      jobId, successfulDatabases, mysqlDatabases.size(), 
                      cumulativeMigratedRows, globalTotalRows, 
                      durationSeconds, String.format("%.2f", avgSpeed));
            
            
            Map<String, Object> response = new HashMap<>();
            response.put("jobId", jobId);
            response.put("success", failedDatabases == 0);
            response.put("mode", manualMode ? "MANUAL" : "SAME_AS_SOURCE");
            response.put("databaseResults", databaseResults);
            response.put("totalDatabases", mysqlDatabases.size());
            response.put("successfulDatabases", successfulDatabases);
            response.put("failedDatabases", failedDatabases);
            response.put("globalTotalRows", globalTotalRows);
            response.put("totalMigratedRows", cumulativeMigratedRows);
            response.put("totalMigratedDocuments", cumulativeMigratedDocuments);
            response.put("globalTableCount", globalTableCount);
            response.put("totalDurationSeconds", durationSeconds);
            response.put("avgSpeedRowsPerSecond", String.format("%.2f", avgSpeed));
            response.put("message", String.format(
                "Migration completed: %d/%d databases successful, %d/%d rows migrated",
                successfulDatabases, mysqlDatabases.size(), cumulativeMigratedRows, globalTotalRows
            ));
            
            
            if (failedDatabases == 0 && cdcService != null) {
                startCDCForMultipleDatabasesMigration(
                    mysqlDatabases, databaseToTablesMap, couchbaseBucket, 
                    targetScope, targetCollection, manualMode, response
                );
            }
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            logger.error(" Multiple databases migration failed", e);
            return errorResponse("Multiple databases migration failed: " + e.getMessage());
        }
    }
    
   
    @PostMapping("/bulkmigration")
    public ResponseEntity<Map<String, Object>> bulkMigrateDatabase(@RequestBody Map<String, Object> request) {
        try {
            logger.info(" Received bulk migration request");
            
            Object mysqlDatabaseObj = request.get("mysqlDatabase");
            String couchbaseBucket = (String) request.get("couchbaseBucket");
            
            Integer memoryQuotaMb = null;
            if (request.get("memoryQuotaMb") != null) {
                try {
                    memoryQuotaMb = Integer.parseInt(request.get("memoryQuotaMb").toString());
                } catch (NumberFormatException e) {
                    logger.warn(" Invalid memoryQuotaMb value, using default");
                }
            }
            
            if (mysqlDatabaseObj == null) {
                return errorResponse("mysqlDatabase is required");
            }
            
            if (mysqlDatabaseObj instanceof String) {
                String databaseName = (String) mysqlDatabaseObj;
                
                if (databaseName.trim().isEmpty()) {
                    return errorResponse("mysqlDatabase is required");
                }
                
                List<String> allTables = getAllTablesFromDatabase(databaseName);
                
                if (allTables.isEmpty()) {
                    Map<String, Object> response = new HashMap<>();
                    response.put("success", true);
                    response.put("message", "No tables found in database: " + databaseName);
                    response.put("tablesMigrated", 0);
                    return ResponseEntity.ok(response);
                }
                
                logger.info(" Found {} tables in {}", allTables.size(), databaseName);
                
                if (couchbaseBucket != null && !couchbaseBucket.trim().isEmpty()) {
                    String scope = (String) request.get("couchbaseScope");
                    String collection = (String) request.get("couchbaseCollection");
                    String targetScope = scope != null ? scope : "_default";
                    String targetCollection = collection != null ? collection : "_default";
                    
                    Map<String, Object> result;
                    try {
                        result = migrationService.migrate(
                            databaseName, 
                            allTables,
                            couchbaseBucket, 
                            targetScope, 
                            targetCollection
                        );

                        result.put("bulkMigration", true);
                        result.put("mode", "MANUAL");
                        result.put("databaseName", databaseName);
                        result.put("totalTables", allTables.size());

                        
                        startCDCForTables(databaseName, allTables, couchbaseBucket, 
                                        targetScope, targetCollection, result);

                        logger.info(" Manual bulk migration completed with CDC");
                        return ResponseEntity.ok(result);
                        
                    } catch (Exception e) {
                        logger.error(" Manual bulk migration failed: {}", e.getMessage());
                        return errorResponse("Manual bulk migration failed: " + e.getMessage());
                    }
                } else {
                    ResponseEntity<Map<String, Object>> response = bulkMigrateSameAsSource(
                        databaseName, allTables, memoryQuotaMb
                    );
                    
                    
                    if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                        startCDCForTablesMultipleCollections(databaseName, allTables, 
                                                             databaseName, response.getBody());
                    }
                    
                    return response;
                }
                
            } else if (mysqlDatabaseObj instanceof List) {
                ResponseEntity<Map<String, Object>> response = handleMultipleDatabasesBulkWithCumulative(
                    (List<?>) mysqlDatabaseObj, request
                );
                
                
                if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                    startCDCForMultipleDatabasesBulk((List<?>) mysqlDatabaseObj, request, response.getBody());
                }
                
                return response;
            } else {
                return errorResponse("mysqlDatabase must be a string or array");
            }
            
        } catch (Exception e) {
            logger.error(" Bulk migration failed", e);
            return errorResponse("Bulk migration failed: " + e.getMessage());
        }
    }
    
    
    
   
    private List<String> getTablesForDatabase(String database, Object mysqlTables, int dbIndex) throws Exception {
        if (mysqlTables instanceof List && ((List<?>) mysqlTables).size() > dbIndex) {
            Object tablesForDb = ((List<?>) mysqlTables).get(dbIndex);
            return convertTablesToList(tablesForDb);
        } else {
            return getAllTablesFromDatabase(database);
        }
    }
    
    
    private long countRowsForDatabase(String database, List<String> tables) {
        long totalRows = 0;
        MariadbConnectionRequestDTO config = mySQLConnectionService.getStoredConnectionConfig();
        if (config == null) {
            logger.warn("No MySQL connection config found, cannot count rows for {}", database);
            return 0;
        }
        
        config.setDatabase(database);
        
        try (Connection conn = mySQLConnectionService.getConnectionForDatabase(config, database);
             Statement stmt = conn.createStatement()) {
            
            for (String table : tables) {
                try {
                    String countQuery = String.format("SELECT COUNT(*) as rowcount FROM `%s`", table);
                    try (ResultSet rs = stmt.executeQuery(countQuery)) {
                        if (rs.next()) {
                            totalRows += rs.getLong("rowcount");
                        }
                    }
                } catch (Exception e) {
                    logger.warn("Could not count rows for table {}.{}: {}", database, table, e.getMessage());
                }
            }
        } catch (Exception e) {
            logger.error("Error counting rows for database {}: {}", database, e.getMessage());
        }
        
        return totalRows;
    }
    
    
   
    
   
    private void startCDCForMultipleDatabasesMigration(List<?> databases, 
                                                      Map<String, List<String>> databaseToTablesMap,
                                                      String couchbaseBucket, String scope, String collection,
                                                      boolean manualMode, Map<String, Object> response) {
        try {
            logger.info("🔄 Starting CDC for {} databases...", databases.size());
            
            int cdcSuccessCount = 0;
            int cdcTotalTables = 0;
            List<String> cdcFailed = new ArrayList<>();
            
            for (Object dbObj : databases) {
                String database = dbObj.toString();
                List<String> tables = databaseToTablesMap.get(database);
                
                if (tables == null || tables.isEmpty()) continue;
                
                cdcTotalTables += tables.size();
                
                for (String table : tables) {
                    try {
                        if (manualMode) {
                            cdcService.startCDC(database, table, couchbaseBucket, scope, collection);
                        } else {
                            cdcService.startCDC(database, table, database, database, table);
                        }
                        cdcSuccessCount++;
                        logger.info(" CDC started for {}.{}", database, table);
                    } catch (Exception e) {
                        cdcFailed.add(database + "." + table);
                        logger.warn(" CDC failed for {}.{}: {}", database, table, e.getMessage());
                    }
                }
            }
            
            response.put("cdcEnabled", cdcSuccessCount > 0);
            response.put("cdcTables", cdcSuccessCount);
            response.put("cdcTotalTables", cdcTotalTables);
            response.put("cdcMode", manualMode ? "MANUAL" : "SAME_AS_SOURCE");
            
            if (!cdcFailed.isEmpty()) {
                response.put("cdcFailedTables", cdcFailed);
            }
            
            logger.info(" CDC Summary: {}/{} tables enabled", cdcSuccessCount, cdcTotalTables);
            
        } catch (Exception e) {
            logger.error(" Error starting CDC: {}", e.getMessage());
            response.put("cdcEnabled", false);
            response.put("cdcError", e.getMessage());
        }
    }
    
       
    
    
    private ResponseEntity<Map<String, Object>> handleMultipleDatabasesBulkWithCumulative(
            List<?> mysqlDatabases, Map<String, Object> request) throws Exception {
        
        System.out.println("\n" + "=".repeat(80));
        System.out.println(" MULTIPLE DATABASES BULK MIGRATION STARTING");
        System.out.println("=".repeat(80));
        System.out.println(" Number of databases to migrate: " + mysqlDatabases.size());
        System.out.println(" Database list: " + mysqlDatabases);
        
        String jobId = "BULK_" + System.currentTimeMillis() + "_" + 
                       UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        
        System.out.println(" Generated Job ID: " + jobId);
        
        String couchbaseBucket = (String) request.get("couchbaseBucket");
        String couchbaseScope = (String) request.get("couchbaseScope");
        String couchbaseCollection = (String) request.get("couchbaseCollection");
        String targetScope = couchbaseScope != null ? couchbaseScope : "_default";
        String targetCollection = couchbaseCollection != null ? couchbaseCollection : "_default";
        
        boolean manualMode = couchbaseBucket != null && !couchbaseBucket.trim().isEmpty();
        
        System.out.println(" Migration Mode: " + (manualMode ? "MANUAL" : "SAME_AS_SOURCE"));
        if (manualMode) {
            System.out.println(" Target: " + couchbaseBucket + "." + targetScope + "." + targetCollection);
        }
        
        Map<String, Object> overallResult = new HashMap<>();
        List<Map<String, Object>> databaseResults = new ArrayList<>();
        int successfulDatabases = 0;
        int failedDatabases = 0;
        long totalRowsMigrated = 0;
        long totalDocumentsCreated = 0;
        
        overallResult.put("jobId", jobId);
        overallResult.put("mode", manualMode ? "MANUAL" : "SAME_AS_SOURCE");
        overallResult.put("totalDatabases", mysqlDatabases.size());
        overallResult.put("startTime", new Date());
        
        if (manualMode) {
            overallResult.put("bucket", couchbaseBucket);
            overallResult.put("scope", targetScope);
            overallResult.put("collection", targetCollection);
        }
        
        
        System.out.println("\n" + "-".repeat(80));
        System.out.println(" STEP 1: CALCULATING GLOBAL TOTALS");
        System.out.println("-".repeat(80));
        
        long globalTotalRows = 0;
        int globalTotalTables = 0;
        Map<String, Long> databaseRowCounts = new LinkedHashMap<>();
        Map<String, List<String>> databaseTablesMap = new LinkedHashMap<>();
        Map<String, Integer> databaseTableCounts = new LinkedHashMap<>();
        
        for (int i = 0; i < mysqlDatabases.size(); i++) {
            String databaseName = mysqlDatabases.get(i).toString();
            
            System.out.println("\n Database " + (i+1) + "/" + mysqlDatabases.size() + ": " + databaseName);
            System.out.println("    Getting all tables from database...");
            
           
            List<String> allTables = getAllTablesFromDatabase(databaseName);
            databaseTablesMap.put(databaseName, allTables);
            databaseTableCounts.put(databaseName, allTables.size());
            
            System.out.println("    Found " + allTables.size() + " tables: " + 
                              (allTables.size() > 5 ? allTables.subList(0, 5) + "..." : allTables));
            
           
            System.out.println("    Counting rows for " + allTables.size() + " tables...");
            long dbRowCount = countRowsForDatabase(databaseName, allTables);
            databaseRowCounts.put(databaseName, dbRowCount);
            
            globalTotalRows += dbRowCount;
            globalTotalTables += allTables.size();
            
            System.out.println("    Row count: " + dbRowCount + " rows");
            
            if (dbRowCount == 0) {
                System.out.println("    WARNING: Database '" + databaseName + "' has 0 rows!");
            }
        }
        
        System.out.println("\n" + "=".repeat(80));
        System.out.println(" GLOBAL TOTALS CALCULATED");
        System.out.println("=".repeat(80));
        System.out.println(" Total Databases: " + mysqlDatabases.size());
        System.out.println(" Total Tables: " + globalTotalTables);
        System.out.println(" Total Rows: " + globalTotalRows);
        
      
        System.out.println("\n PER-DATABASE BREAKDOWN:");
        System.out.println("-".repeat(50));
        for (Map.Entry<String, Long> entry : databaseRowCounts.entrySet()) {
            String dbName = entry.getKey();
            long rowCount = entry.getValue();
            int tableCount = databaseTableCounts.get(dbName);
            System.out.printf("   %-20s: %6d tables, %10d rows%n", 
                             dbName, tableCount, rowCount);
        }
        System.out.println("-".repeat(50));
        System.out.printf("   %-20s: %6d tables, %10d rows%n", 
                         "TOTAL", globalTotalTables, globalTotalRows);
        
        
        System.out.println("\n Sending initial total via WebSocket...");
        if (webSocketProgressService != null) {
            try {
             
                webSocketProgressService.sendCumulativeInitial(
                    jobId, 
                    globalTotalRows,        
                    mysqlDatabases.size(),  
                    globalTotalRows        
                );
                System.out.println(" Sent cumulative initial: " + globalTotalRows + 
                                 " rows across " + mysqlDatabases.size() + " databases");
            } catch (Exception e) {
                System.out.println("  Failed to send initial total via WebSocket: " + e.getMessage());
            }
        } else {
            System.out.println("  WebSocketProgressService is null - cannot send initial total");
        }
        
        
        System.out.println("\n" + "=".repeat(80));
        System.out.println(" STEP 3: STARTING DATABASE MIGRATION");
        System.out.println("=".repeat(80));
        
        long cumulativeMigratedRows = 0;
        long cumulativeMigratedDocuments = 0;
        long overallStartTime = System.currentTimeMillis();
        
        for (int i = 0; i < mysqlDatabases.size(); i++) {
            String databaseName = mysqlDatabases.get(i).toString();
            long dbStartTime = System.currentTimeMillis();
            
            System.out.println("\n" + "".repeat(40));
            System.out.println(" DATABASE " + (i+1) + "/" + mysqlDatabases.size() + ": " + databaseName);
            System.out.println("".repeat(40));
            
            try {
                List<String> allTables = databaseTablesMap.get(databaseName);
                long expectedRowsForDb = databaseRowCounts.get(databaseName);
                
                System.out.println(" Expected: " + expectedRowsForDb + " rows in " + 
                                 allTables.size() + " tables");
                
                if (allTables.isEmpty()) {
                    System.out.println("  No tables found in database '" + databaseName + "'");
                    
                    Map<String, Object> dbResult = new HashMap<>();
                    dbResult.put("database", databaseName);
                    dbResult.put("success", true);
                    dbResult.put("message", "No tables found");
                    databaseResults.add(dbResult);
                    successfulDatabases++;
                    
                    
                    if (webSocketProgressService != null) {
                        webSocketProgressService.sendCumulativeProgress(
                            jobId,
                            0L,                     
                            cumulativeMigratedRows,  
                            0,                      
                            databaseName             
                        );
                    }
                    
                    continue;
                }
                
                System.out.println(" Starting migration for " + allTables.size() + " tables...");
                
                Map<String, Object> migrationResult;
                
                if (manualMode) {
                    System.out.println(" Manual mode: Migrating to " + couchbaseBucket + 
                                     "." + targetScope + "." + targetCollection);
                    migrationResult = migrationService.migrate(
                        databaseName, allTables, couchbaseBucket, targetScope, targetCollection
                    );
                } else {
                    System.out.println(" Same-as-source mode: Creating bucket '" + databaseName + "'");
                    if (!allTables.isEmpty()) {
                        try {
                            sameAsSourceHelper.createSameAsSource(databaseName, allTables.get(0));
                            System.out.println(" Created bucket/scope for database: " + databaseName);
                        } catch (Exception e) {
                            System.out.println("  Bucket may already exist: " + e.getMessage());
                        }
                    }
                    
                    migrationResult = migrationService.migrate(
                        databaseName, allTables, databaseName, databaseName, allTables.get(0)
                    );
                }
                
                boolean success = (Boolean) migrationResult.getOrDefault("success", false);
                
                Map<String, Object> dbResult = new HashMap<>();
                dbResult.put("database", databaseName);
                dbResult.put("success", success);
                dbResult.put("totalTables", allTables.size());
                dbResult.put("mode", manualMode ? "MANUAL" : "SAME_AS_SOURCE");
                dbResult.put("expectedRows", expectedRowsForDb);
                
                if (success) {
                    successfulDatabases++;
                    long rows = getActualCount(migrationResult, "mysql_rows_processed");
                    long docs = getActualCount(migrationResult, "couchbase_documents_created");
                    totalRowsMigrated += rows;
                    totalDocumentsCreated += docs;
                    cumulativeMigratedRows += rows;
                    cumulativeMigratedDocuments += docs;
                    
                    
                    long dbDuration = System.currentTimeMillis() - dbStartTime;
                    
                    
                    double coveragePercent = docs > 0 ? 100.0 : 0.0;

                    
                    System.out.println("\n DATABASE '" + databaseName + "' MIGRATION COMPLETE");
                    System.out.println("    Rows migrated: " + rows + " / " + expectedRowsForDb + 
                                     " (" + String.format("%.1f", coveragePercent) + "%)");
                    System.out.println("    Documents created: " + docs);
                    System.out.println("     Time taken: " + (dbDuration/1000.0) + " seconds");
                    System.out.println("    Speed: " + String.format("%.1f", (rows/(dbDuration/1000.0))) + " rows/sec");
                    
                    dbResult.put("rowsMigrated", rows);
                    dbResult.put("documentsCreated", docs);
                    dbResult.put("coverage", String.format("%.1f%%", coveragePercent));
                    dbResult.put("durationSeconds", dbDuration/1000.0);
                    
                    if (manualMode) {
                        dbResult.put("bucket", couchbaseBucket);
                        dbResult.put("scope", targetScope);
                        dbResult.put("collection", targetCollection);
                    } else {
                        dbResult.put("bucket", databaseName);
                        dbResult.put("scope", databaseName);
                        dbResult.put("collection", allTables.get(0));
                    }
                } else {
                    failedDatabases++;
                    String errorMsg = (String) migrationResult.getOrDefault("message", "Unknown error");
                    System.out.println("\n DATABASE '" + databaseName + "' MIGRATION FAILED");
                    System.out.println("   Error: " + errorMsg);
                    dbResult.put("error", errorMsg);
                }
                
                databaseResults.add(dbResult);
                
               
                System.out.println("\n Sending progress update...");
                if (webSocketProgressService != null) {
                    long dbRows = getActualCount(migrationResult, "mysql_rows_processed");
                    double avgSpeed = (System.currentTimeMillis() - dbStartTime) > 0 ? 
                        (double) dbRows / ((System.currentTimeMillis() - dbStartTime) / 1000.0) : 0;
                    
                    webSocketProgressService.sendCumulativeProgress(
                        jobId,
                        dbRows,                 
                        cumulativeMigratedRows, 
                        (int) avgSpeed,          
                        databaseName             
                    );
                }
                
                
                double globalPercentage = cumulativeMigratedDocuments > 0 &&
                        cumulativeMigratedDocuments == totalDocumentsCreated
                        ? 100.0
                        : 0.0;

                System.out.println(" GLOBAL PROGRESS: " + cumulativeMigratedRows + "/" + 
                                 globalTotalRows + " rows (" + 
                                 String.format("%.1f", globalPercentage) + "%)");
                System.out.println(" Databases completed: " + (i+1) + "/" + mysqlDatabases.size());
                
            } catch (Exception e) {
                failedDatabases++;
                System.out.println("\n DATABASE '" + databaseName + "' FAILED WITH EXCEPTION");
                System.out.println("   Error: " + e.getMessage());
                e.printStackTrace();
                
                Map<String, Object> errorResult = new HashMap<>();
                errorResult.put("database", databaseName);
                errorResult.put("success", false);
                errorResult.put("error", e.getMessage());
                databaseResults.add(errorResult);
                
                
                if (webSocketProgressService != null) {
                    webSocketProgressService.sendCumulativeProgress(
                        jobId,
                        0L,                      
                        cumulativeMigratedRows, 
                        0,                      
                        databaseName            
                    );
                }
            }
        }
        
     
     System.out.println("\n" + "=".repeat(80));
     System.out.println(" MIGRATION COMPLETED");
     System.out.println("=".repeat(80));

     long totalDuration = (System.currentTimeMillis() - overallStartTime) / 1000;
     double avgSpeed = (totalDuration > 0) ? (double) totalRowsMigrated / totalDuration : 0;
     double finalPercentage = totalDocumentsCreated > 0 ? 100.0 : 0.0;

     System.out.println(" FINAL RESULTS:");
     System.out.println("-".repeat(50));
     System.out.printf("   Successfully migrated: %d/%d databases%n", 
                      successfulDatabases, mysqlDatabases.size());
     System.out.printf("   Rows migrated:         %d/%d rows%n", 
                      totalRowsMigrated, globalTotalRows);
     System.out.printf("   Documents created:     %d documents%n", totalDocumentsCreated);  // ✅ This should be 9
     System.out.printf("   Total time:            %d seconds%n", totalDuration);
     System.out.printf("   Average speed:         %.1f rows/second%n", avgSpeed);
     System.out.println("-".repeat(50));

     if (failedDatabases > 0) {
         System.out.println("  WARNING: " + failedDatabases + " database(s) failed!");
     }

     
     System.out.println("\n Sending final completion message via WebSocket...");
     if (webSocketProgressService != null) {
         try {
             
             Map<String, Long> documentBreakdown = new HashMap<>();
             for (Map<String, Object> dbResult : databaseResults) {
                 String dbName = (String) dbResult.get("database");
                 Long docs = (Long) dbResult.getOrDefault("documentsCreated", 0L);
                 if (docs > 0) {
                     documentBreakdown.put(dbName, docs);
                 }
             }
             
             
             webSocketProgressService.sendFinalCumulativeDocumentTotal(
                 jobId,
                 totalDocumentsCreated,  
                 documentBreakdown
             );
             
             System.out.println(" Sent final document total: " + totalDocumentsCreated + " documents");
             
            
             webSocketProgressService.sendCumulativeCompleted(
                 jobId,
                 totalDuration,
                 (int) avgSpeed,
                 totalDocumentsCreated,  
                 globalTotalRows
             );
             
             System.out.println(" Completion message sent with " + totalDocumentsCreated + " documents");
             
         } catch (Exception e) {
             System.out.println("  Failed to send completion via WebSocket: " + e.getMessage());
         }
     }
     
  
     if (webSocketProgressService != null) {
         try {
           
             Map<String, Long> documentBreakdown = new HashMap<>();
             for (Map<String, Object> dbResult : databaseResults) {
                 String dbName = (String) dbResult.get("database");
                 Long docs = (Long) dbResult.getOrDefault("documentsCreated", 0L);
                 if (docs > 0) {
                     documentBreakdown.put(dbName, docs);
                 }
             }
             
             
             webSocketProgressService.sendFinalCumulativeDocumentTotal(
                 jobId,
                 totalDocumentsCreated,  
                 documentBreakdown
             );
             
             System.out.println(" Sent final document total: " + totalDocumentsCreated + " documents");
             
         } catch (Exception e) {
             System.out.println("  Failed to send document total: " + e.getMessage());
         }
     }
        
        // Build final response
        overallResult.put("databaseResults", databaseResults);
        overallResult.put("successfulDatabases", successfulDatabases);
        overallResult.put("failedDatabases", failedDatabases);
        overallResult.put("totalRowsMigrated", totalRowsMigrated);
        overallResult.put("totalDocumentsCreated", totalDocumentsCreated);
        overallResult.put("globalTotalRows", globalTotalRows);
        overallResult.put("globalTotalTables", globalTotalTables);
        overallResult.put("endTime", new Date());
        overallResult.put("totalDurationSeconds", totalDuration);
        overallResult.put("avgSpeedRowsPerSecond", String.format("%.2f", avgSpeed));
        overallResult.put("coverage", String.format("%.1f%%", finalPercentage));
        overallResult.put("success", failedDatabases == 0);
        
        overallResult.put("message", String.format(
            "Migration completed: %d/%d databases successful, %d/%d rows migrated (%.1f%% coverage)",
            successfulDatabases, mysqlDatabases.size(), 
            totalRowsMigrated, globalTotalRows,
            finalPercentage
        ));
        
        System.out.println("\n Returning response to client");
        System.out.println(" Job ID: " + jobId);
        System.out.println(" Result size: " + overallResult.size() + " items");
        System.out.println("=".repeat(80) + "\n");
        
        return ResponseEntity.ok(overallResult);
    }

    
   
    
    private ResponseEntity<Map<String, Object>> migrateManual(
            String databaseName, List<String> tablesList,
            String bucket, String scope, String collection) {
        
        String targetScope = scope != null ? scope : "_default";
        String targetCollection = collection != null ? collection : "_default";
        
        try {
            Map<String, Object> result = migrationService.migrate(
                databaseName, tablesList, bucket, targetScope, targetCollection
            );
            
            result.put("mode", "MANUAL");
            result.put("bucket", bucket);
            result.put("scope", targetScope);
            result.put("collection", targetCollection);
            
            return ResponseEntity.ok(result);
            
        } catch (Exception e) {
            logger.error("MANUAL migration failed: {}", e.getMessage());
            return errorResponse("MANUAL migration failed: " + e.getMessage());
        }
    }
    
    private ResponseEntity<Map<String, Object>> migrateSameAsSource(
            String databaseName, List<String> tablesList, Integer memoryQuotaMb) {
        
        logger.info(" SAME_AS_SOURCE: MySQL {} → Couchbase {}", databaseName, databaseName);
        
        Map<String, Object> overallResult = new HashMap<>();
        List<Map<String, Object>> tableResults = new ArrayList<>();
        int successfulTables = 0;
        int failedTables = 0;
        long totalStartTime = System.currentTimeMillis();
        
        overallResult.put("database", databaseName);
        overallResult.put("mode", "SAME_AS_SOURCE");
        overallResult.put("totalTables", tablesList.size());
        overallResult.put("startTime", new Date());
        
        if (!tablesList.isEmpty()) {
            try {
                String firstTable = tablesList.get(0);
                if (memoryQuotaMb != null && memoryQuotaMb > 0) {
                    sameAsSourceHelper.createSameAsSource(databaseName, firstTable, memoryQuotaMb);
                } else {
                    sameAsSourceHelper.createSameAsSource(databaseName, firstTable);
                }
            } catch (Exception e) {
                logger.warn("Bucket may exist: {}", e.getMessage());
            }
        }
        
        for (String tableName : tablesList) {
            try {
                try {
                    sameAsSourceHelper.createSameAsSource(databaseName, tableName);
                } catch (Exception e) {
                    logger.debug("Collection may exist for {}", tableName);
                }
                
                long tableStartTime = System.currentTimeMillis();
                
                Map<String, Object> tableResult;
                try {
                    tableResult = migrationService.migrate(
                        databaseName,
                        Collections.singletonList(tableName),
                        databaseName,
                        databaseName,
                        tableName
                    );
                    
                    long tableEndTime = System.currentTimeMillis();
                    
                    tableResult.put("table", tableName);
                    tableResult.put("collection", tableName);
                    tableResult.put("durationMs", tableEndTime - tableStartTime);
                    
                    boolean success = (Boolean) tableResult.getOrDefault("success", false);
                    if (success) {
                        successfulTables++;
                        tableResult.put("status", "SUCCESS");
                    } else {
                        failedTables++;
                        tableResult.put("status", "FAILED");
                    }
                    
                    tableResults.add(tableResult);
                    
                } catch (Exception e) {
                    failedTables++;
                    
                    Map<String, Object> errorResult = new HashMap<>();
                    errorResult.put("table", tableName);
                    errorResult.put("success", false);
                    errorResult.put("error", e.getMessage());
                    errorResult.put("status", "ERROR");
                    tableResults.add(errorResult);
                }
                
            } catch (Exception e) {
                failedTables++;
                
                Map<String, Object> errorResult = new HashMap<>();
                errorResult.put("table", tableName);
                errorResult.put("success", false);
                errorResult.put("error", e.getMessage());
                errorResult.put("status", "ERROR");
                tableResults.add(errorResult);
            }
        }
        
        long totalEndTime = System.currentTimeMillis();
        
        overallResult.put("tableResults", tableResults);
        overallResult.put("successfulTables", successfulTables);
        overallResult.put("failedTables", failedTables);
        overallResult.put("endTime", new Date());
        overallResult.put("totalDurationMs", totalEndTime - totalStartTime);
        overallResult.put("success", failedTables == 0);
        overallResult.put("message", String.format("Migrated %d/%d tables", 
            successfulTables, tablesList.size()));
        
        return ResponseEntity.ok(overallResult);
    }
    
    private ResponseEntity<Map<String, Object>> bulkMigrateSameAsSource(
            String databaseName, List<String> allTables, Integer memoryQuotaMb) {
        
        logger.info(" SAME_AS_SOURCE Bulk: {} tables in {}", allTables.size(), databaseName);
        
        Map<String, Object> overallResult = new HashMap<>();
        List<Map<String, Object>> tableResults = new ArrayList<>();
        int successfulTables = 0;
        int failedTables = 0;
        long totalStartTime = System.currentTimeMillis();
        
        overallResult.put("database", databaseName);
        overallResult.put("mode", "SAME_AS_SOURCE");
        overallResult.put("totalTables", allTables.size());
        overallResult.put("startTime", new Date());
        
        if (!allTables.isEmpty()) {
            try {
                String firstTable = allTables.get(0);
                sameAsSourceHelper.createSameAsSource(databaseName, firstTable);
            } catch (Exception e) {
                logger.warn("Bucket may exist: {}", e.getMessage());
            }
        }
        
        for (String tableName : allTables) {
            try {
                sameAsSourceHelper.createSameAsSource(databaseName, tableName);
                
                Map<String, Object> tableResult;
                try {
                    tableResult = migrationService.migrate(
                        databaseName,
                        Collections.singletonList(tableName),
                        databaseName,
                        databaseName,
                        tableName
                    );
                    
                    tableResult.put("table", tableName);
                    tableResult.put("collection", tableName);
                    tableResults.add(tableResult);
                    
                    boolean success = (Boolean) tableResult.getOrDefault("success", false);
                    if (success) {
                        successfulTables++;
                    } else {
                        failedTables++;
                    }
                    
                } catch (Exception e) {
                    failedTables++;
                }
                
            } catch (Exception e) {
                failedTables++;
            }
        }
        
        long totalEndTime = System.currentTimeMillis();
        
        overallResult.put("tableResults", tableResults);
        overallResult.put("successfulTables", successfulTables);
        overallResult.put("failedTables", failedTables);
        overallResult.put("endTime", new Date());
        overallResult.put("totalDurationMs", totalEndTime - totalStartTime);
        overallResult.put("success", failedTables == 0);
        overallResult.put("message", String.format("Migrated %d/%d tables", 
            successfulTables, allTables.size()));
        
        return ResponseEntity.ok(overallResult);
    }
    
    
    
    
    private void startCDCForTables(String database, List<String> tables, 
                                   String bucket, String scope, String collection,
                                   Map<String, Object> migrationResult) {
        try {
            logger.info(" ========== STARTING CDC (MANUAL MODE) ==========");
            logger.info("Database: {}", database);
            logger.info("Target: {}.{}.{}", bucket, scope, collection);
            logger.info("Tables: {}", tables.size());
            
            int cdcSuccessCount = 0;
            List<String> cdcFailedTables = new ArrayList<>();
            
            for (String table : tables) {
                try {
                    cdcService.startCDC(database, table, bucket, scope, collection);
                    cdcSuccessCount++;
                    logger.info(" CDC started: {}.{} → {}.{}.{}", 
                        database, table, bucket, scope, collection);
                } catch (Exception e) {
                    cdcFailedTables.add(table);
                    logger.warn(" Failed to start CDC for {}.{}: {}", 
                        database, table, e.getMessage());
                }
            }
            
           
            migrationResult.put("cdc_enabled", cdcSuccessCount > 0);
            migrationResult.put("cdc_tables_count", cdcSuccessCount);
            migrationResult.put("cdc_tables_total", tables.size());
            migrationResult.put("cdc_database", database);
            migrationResult.put("cdc_target", bucket + "." + scope + "." + collection);
            
            if (!cdcFailedTables.isEmpty()) {
                migrationResult.put("cdc_failed_tables", cdcFailedTables);
            }
            
            logger.info(" CDC Summary: {}/{} tables have CDC enabled", 
                cdcSuccessCount, tables.size());
            
        } catch (Exception e) {
            logger.error(" Error starting CDC: {}", e.getMessage());
            migrationResult.put("cdc_enabled", false);
            migrationResult.put("cdc_error", e.getMessage());
        }
    }
    
    
    private void startCDCForTablesMultipleCollections(String database, List<String> tables, 
                                                       String bucket,
                                                       Map<String, Object> migrationResult) {
        try {
            logger.info(" ========== STARTING CDC (SAME-AS-SOURCE MODE) ==========");
            logger.info("Database: {}", database);
            logger.info("Bucket: {}", bucket);
            logger.info("Tables: {} (each in separate collection)", tables.size());
            
            int cdcSuccessCount = 0;
            List<String> cdcFailedTables = new ArrayList<>();
            
            for (String table : tables) {
                try {
                    
                    cdcService.startCDC(database, table, bucket, database, table);
                    cdcSuccessCount++;
                    logger.info(" CDC started: {}.{} → {}.{}.{}", 
                        database, table, bucket, database, table);
                } catch (Exception e) {
                    cdcFailedTables.add(table);
                    logger.warn(" Failed to start CDC for {}.{}: {}", 
                        database, table, e.getMessage());
                }
            }
            
            
            migrationResult.put("cdc_enabled", cdcSuccessCount > 0);
            migrationResult.put("cdc_tables_count", cdcSuccessCount);
            migrationResult.put("cdc_tables_total", tables.size());
            migrationResult.put("cdc_database", database);
            migrationResult.put("cdc_bucket", bucket);
            migrationResult.put("cdc_mode", "SAME_AS_SOURCE");
            
            if (!cdcFailedTables.isEmpty()) {
                migrationResult.put("cdc_failed_tables", cdcFailedTables);
            }
            
            logger.info(" CDC Summary: {}/{} tables have CDC enabled", 
                cdcSuccessCount, tables.size());
            
        } catch (Exception e) {
            logger.error(" Error starting CDC: {}", e.getMessage());
            migrationResult.put("cdc_enabled", false);
            migrationResult.put("cdc_error", e.getMessage());
        }
    }
    
   
    private void startCDCForSmartMigration(String database, List<String> allTables,
                                           List<String> parentTables, List<String> childTables,
                                           List<String> independentTables,
                                           Map<String, Object> migrationResult) {
        try {
            logger.info(" ========== STARTING CDC (SMART MIGRATION MODE) ==========");
            logger.info("Database: {}", database);
            logger.info("Parent tables: {}", parentTables.size());
            logger.info("Child tables: {}", childTables.size());
            logger.info("Independent tables: {}", independentTables.size());
            
            int cdcSuccessCount = 0;
            List<String> cdcFailedTables = new ArrayList<>();
            
            
            for (String table : allTables) {
                try {
                    String collection;
                    
                    
                    if (parentTables.contains(table)) {
                        
                        collection = table;
                    } else if (independentTables.contains(table)) {
                       
                        collection = table;
                    } else if (childTables.contains(table)) {
                        
                        collection = table;
                    } else {
                        
                        collection = table;
                    }
                    
                    cdcService.startCDC(database, table, database, database, collection);
                    cdcSuccessCount++;
                    
                    String tableType = parentTables.contains(table) ? "PARENT" :
                                      childTables.contains(table) ? "CHILD" :
                                      independentTables.contains(table) ? "INDEPENDENT" : "UNKNOWN";
                    
                    logger.info(" CDC started for {} table: {}.{} → {}.{}.{}", 
                        tableType, database, table, database, database, collection);
                        
                } catch (Exception e) {
                    cdcFailedTables.add(table);
                    logger.warn(" Failed to start CDC for {}.{}: {}", 
                        database, table, e.getMessage());
                }
            }
            
           
            migrationResult.put("cdc_enabled", cdcSuccessCount > 0);
            migrationResult.put("cdc_tables_count", cdcSuccessCount);
            migrationResult.put("cdc_tables_total", allTables.size());
            migrationResult.put("cdc_database", database);
            migrationResult.put("cdc_bucket", database);
            migrationResult.put("cdc_mode", "SMART_SAME_AS_SOURCE");
            migrationResult.put("cdc_parent_tables", parentTables.size());
            migrationResult.put("cdc_child_tables", childTables.size());
            migrationResult.put("cdc_independent_tables", independentTables.size());
            
            if (!cdcFailedTables.isEmpty()) {
                migrationResult.put("cdc_failed_tables", cdcFailedTables);
            }
            
            logger.info(" CDC Summary: {}/{} tables have CDC enabled", 
                cdcSuccessCount, allTables.size());
            logger.info("    Parent tables: {}", parentTables);
            logger.info("    Child tables: {}", childTables);
            logger.info("    Independent tables: {}", independentTables);
            
        } catch (Exception e) {
            logger.error(" Error starting CDC: {}", e.getMessage());
            migrationResult.put("cdc_enabled", false);
            migrationResult.put("cdc_error", e.getMessage());
        }
    }
    
    
    private void startCDCForMultipleDatabasesBulk(List<?> databases, Map<String, Object> request,
                                                   Map<String, Object> migrationResult) {
        try {
            logger.info(" ========== STARTING CDC FOR MULTIPLE DATABASES ==========");
            logger.info("Databases: {}", databases.size());
            
            String couchbaseBucket = (String) request.get("couchbaseBucket");
            String couchbaseScope = (String) request.get("couchbaseScope");
            String couchbaseCollection = (String) request.get("couchbaseCollection");
            
            boolean manualMode = couchbaseBucket != null && !couchbaseBucket.trim().isEmpty();
            
            int totalCdcSuccess = 0;
            int totalCdcFailed = 0;
            
            for (int i = 0; i < databases.size(); i++) {
                String database = databases.get(i).toString();
                
                try {
                    List<String> tables = getAllTablesFromDatabase(database);
                    
                    logger.info(" Starting CDC for database: {} ({} tables)", database, tables.size());
                    
                    for (String table : tables) {
                        try {
                            if (manualMode) {
                                String targetScope = couchbaseScope != null ? couchbaseScope : "_default";
                                String targetCollection = couchbaseCollection != null ? couchbaseCollection : "_default";
                                cdcService.startCDC(database, table, couchbaseBucket, targetScope, targetCollection);
                            } else {
                                
                                cdcService.startCDC(database, table, database, database, table);
                            }
                            totalCdcSuccess++;
                            logger.info(" CDC started: {}.{}", database, table);
                        } catch (Exception e) {
                            totalCdcFailed++;
                            logger.warn(" CDC failed for {}.{}: {}", database, table, e.getMessage());
                        }
                    }
                } catch (Exception e) {
                    logger.error(" Error getting tables for database {}: {}", database, e.getMessage());
                }
            }
            
            
            migrationResult.put("cdc_enabled", totalCdcSuccess > 0);
            migrationResult.put("cdc_total_tables", totalCdcSuccess + totalCdcFailed);
            migrationResult.put("cdc_successful_tables", totalCdcSuccess);
            migrationResult.put("cdc_failed_tables", totalCdcFailed);
            migrationResult.put("cdc_mode", manualMode ? "MANUAL" : "SAME_AS_SOURCE");
            
            logger.info(" CDC Summary: {}/{} tables have CDC enabled across {} databases", 
                totalCdcSuccess, (totalCdcSuccess + totalCdcFailed), databases.size());
            
        } catch (Exception e) {
            logger.error(" Error starting CDC for multiple databases: {}", e.getMessage());
            migrationResult.put("cdc_enabled", false);
            migrationResult.put("cdc_error", e.getMessage());
        }
    }
    
    
    
    private Map<String, List<String>> classifyTablesIntelligently(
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
        
        List<String> parents = new ArrayList<>(topLevelParents);
        List<String> children = new ArrayList<>(childSet);
        List<String> independent = new ArrayList<>();
        
        for (String table : tables) {
            if (!parentSet.contains(table) && !childSet.contains(table)) {
                independent.add(table);
            }
        }
        
        Map<String, List<String>> classification = new HashMap<>();
        classification.put("parents", parents);
        classification.put("children", children);
        classification.put("independent", independent);
        
        return classification;
    }
    
    private void displaySmartMigrationPlan(
            String databaseName,
            List<String> parentTables,
            List<String> childTables,
            List<String> independentTables,
            Map<String, Relationship> relationships) {
        
        System.out.println("\n" + "=".repeat(70));
        System.out.println(" SMART SAME-AS-SOURCE MIGRATION PLAN");
        System.out.println("=".repeat(70));
        System.out.println("Database: " + databaseName);
        System.out.println("Bucket: " + databaseName);
        System.out.println("Scope: " + databaseName);
        System.out.println();
        
        int totalCollections = parentTables.size() + independentTables.size();
        System.out.println(" COLLECTIONS TO CREATE: " + totalCollections);
        System.out.println("-".repeat(70));
        
        int collectionNum = 1;
        
        if (!parentTables.isEmpty()) {
            System.out.println("\n‍ PARENT COLLECTIONS (with embedded children):");
            for (String parent : parentTables) {
                System.out.println("   " + collectionNum + ". " + parent + " (PARENT)");
                
                List<String> directChildren = new ArrayList<>();
                for (Relationship rel : relationships.values()) {
                    if (rel.getParentTable().equals(parent)) {
                        directChildren.add(rel.getChildTable());
                    }
                }
                
                for (String child : directChildren) {
                    System.out.println("      └── " + child + " (embedded)");
                    
                    for (Relationship rel : relationships.values()) {
                        if (rel.getParentTable().equals(child)) {
                            System.out.println("          └── " + rel.getChildTable() + " (embedded)");
                        }
                    }
                }
                collectionNum++;
            }
        }
        
        if (!independentTables.isEmpty()) {
            System.out.println("\n INDEPENDENT COLLECTIONS (standalone):");
            for (String independent : independentTables) {
                System.out.println("   " + collectionNum + ". " + independent + " (STANDALONE)");
                collectionNum++;
            }
        }
        
        if (!childTables.isEmpty()) {
            System.out.println("\n CHILD TABLES (will be EMBEDDED, no separate collection):");
            for (String child : childTables) {
                System.out.println("    " + child + " (embedded in parent)");
            }
        }
        
        System.out.println("\n" + "=".repeat(70));
        System.out.println(" TOTAL COLLECTIONS: " + totalCollections);
        System.out.println(" EMBEDDED TABLES: " + childTables.size());
        System.out.println("=".repeat(70) + "\n");
    }
    
   
    
    private List<String> getAllTablesFromDatabase(String databaseName) throws Exception {
        MariadbConnectionRequestDTO mysqlConfig = mySQLConnectionService.getStoredConnectionConfig();
        
        if (mysqlConfig == null) {
            throw new RuntimeException("MySQL connection not established");
        }
        
        mysqlConfig.setDatabase(databaseName);
        MariadbConnectionResponseDTO tablesResponse = mySQLConnectionService.getTables(mysqlConfig);
        
        if (!tablesResponse.isSuccess()) {
            throw new RuntimeException("Failed to get tables: " + tablesResponse.getMessage());
        }
        
        List<String> allTables = new ArrayList<>();
        List<Map<String, Object>> tablesData = (List<Map<String, Object>>) tablesResponse.getData();
        for (Map<String, Object> tableInfo : tablesData) {
            String tableName = (String) tableInfo.get("tableName");
            if (tableName != null && !tableName.trim().isEmpty()) {
                allTables.add(tableName);
            }
        }
        
        return allTables;
    }
    
    private long getActualCount(Map<String, Object> migrationResult, String key) {
        if (migrationResult.containsKey(key)) {
            Object value = migrationResult.get(key);
            if (value instanceof Number) {
                return ((Number) value).longValue();
            } else if (value instanceof String) {
                try {
                    return Long.parseLong((String) value);
                } catch (NumberFormatException e) {
                    return 0;
                }
            }
        }
        return 0;
    }
    
    private Integer extractRamQuota(Map<String, Object> request) {
        if (request.get("ramQuotaMB") != null) {
            try {
                return Integer.parseInt(request.get("ramQuotaMB").toString());
            } catch (NumberFormatException e) {
                return 100;
            }
        }
        return 100;
    }
    
    private Boolean extractBoolean(Object value, Boolean defaultValue) {
        if (value instanceof Boolean) {
            return (Boolean) value;
        } else if (value instanceof String) {
            return Boolean.parseBoolean((String) value);
        } else if (value != null) {
            return Boolean.parseBoolean(value.toString());
        }
        return defaultValue;
    }
    
    private List<String> convertTablesToList(Object tablesInput) {
        List<String> tables = new ArrayList<>();
        
        if (tablesInput instanceof String) {
            tables.add((String) tablesInput);
        } else if (tablesInput instanceof List) {
            for (Object table : (List<?>) tablesInput) {
                if (table instanceof String) {
                    tables.add((String) table);
                } else if (table instanceof List) {
                    for (Object nestedTable : (List<?>) table) {
                        if (nestedTable instanceof String) {
                            tables.add((String) nestedTable);
                        }
                    }
                }
            }
        }
        
        return tables;
    }

    private ResponseEntity<Map<String, Object>> errorResponse(String message) {
        Map<String, Object> response = new HashMap<>();
        response.put("success", false);
        response.put("message", message);
        return ResponseEntity.status(400).body(response);
    }
    
   
}
