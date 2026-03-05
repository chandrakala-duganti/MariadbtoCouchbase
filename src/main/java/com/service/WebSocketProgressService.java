//package com.service;
//
//import org.slf4j.Logger;
//
//import org.slf4j.LoggerFactory;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.messaging.simp.SimpMessagingTemplate;
//import org.springframework.stereotype.Service;
//
//
//import com.dto.MigrationProgressDTO;
//
//import java.time.Instant;
//import java.util.HashMap;
//import java.util.Map;
//import java.util.concurrent.ConcurrentHashMap;
//
//@Service
//public class WebSocketProgressService {
//    
//    private static final Logger logger = LoggerFactory.getLogger(WebSocketProgressService.class);
//    
//    @Autowired
//    private SimpMessagingTemplate messagingTemplate;
//    
//    private static final String TOPIC = "/topic/migration-progress";
//    
//    // ========== CUMULATIVE TRACKING MAPS ==========
//    private final Map<String, Long> cumulativeMigratedByJob = new ConcurrentHashMap<>();
//    private final Map<String, Long> cumulativeTotalByJob = new ConcurrentHashMap<>();
//    private final Map<String, Integer> totalDatabasesByJob = new ConcurrentHashMap<>();
//    
// // ADD THESE FIELDS AT TOP OF CLASS
//    private final Map<String, Long> lastSentTime = new ConcurrentHashMap<>();
//    private static final long WS_THROTTLE_MS = 3000; // 3 seconds
//    
//    // ========== BASIC MESSAGE METHODS ==========
//    
//    /**
//     * Send a generic status message
//     */
//    public void sendStatus(String jobId, String status, String message) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", status);
//        data.put("jobId", jobId);
//        data.put("status", status);
//        data.put("message", message);
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.debug("📤 Status [{}]: {} - {}", jobId, status, message);
//    }
//    
//    /**
//     * Send an error message
//     */
//    public void sendError(String jobId, String errorMessage) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "ERROR");
//        data.put("jobId", jobId);
//        data.put("status", "ERROR");
//        data.put("error", errorMessage);
//        data.put("message", "Error: " + errorMessage);
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.error("❌ Error [{}]: {}", jobId, errorMessage);
//    }
//    
//    // ========== SINGLE DATABASE METHODS ==========
//    
//    /**
//     * Send initial total for single database migration
//     */
////    public void sendInitialTotal(String jobId, long totalRows, int totalTables) {
////        Map<String, Object> data = new HashMap<>();
////        data.put("type", "INITIAL_TOTAL");
////        data.put("jobId", jobId);
////        data.put("totalRows", totalRows);
//////        data.put("predictedDocuments", totalRows);
////        data.put("totalTables", totalTables);
////        data.put("message", String.format("Found %,d rows across %d tables", totalRows, totalTables));
////        data.put("timestamp", Instant.now().toString());
////        
////        sendMessage(data);
////        logger.info("📊 Initial Total [{}]: {} rows, {} tables", jobId, totalRows, totalTables);
////    }
//    public void sendInitialTotal(String jobId, long totalRows, int totalTables) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "INITIAL_TOTAL");
//        data.put("jobId", jobId);
//
//        // ✅ MySQL info ONLY
//        data.put("totalRows", totalRows);
//        data.put("totalTables", totalTables);
//
//        data.put(
//            "message",
//            String.format("Found %,d rows across %d tables", totalRows, totalTables)
//        );
//        data.put("timestamp", Instant.now().toString());
//
//        sendMessage(data);
//        logger.info("📊 Initial Total [{}]: {} rows, {} tables", jobId, totalRows, totalTables);
//    }
//
//    
//    /**
//     * Send overall progress update (4 params - backward compatible)
//     */
//  
//    
//    /**
//     * Send overall progress update (6 params - with document counts)
//     */
////    public void sendOverallProgress(String jobId, long rowsMigrated, long totalRows,
////                                   long documentsMigrated, long predictedDocuments,
////                                   int currentSpeed, int completedTables) {
////        double percent = totalRows > 0 ? (rowsMigrated * 100.0 / totalRows) : 0;
////        
////        Map<String, Object> data = new HashMap<>();
////        data.put("type", "OVERALL_PROGRESS");
////        data.put("jobId", jobId);
////        data.put("rowsMigrated", rowsMigrated);
////        data.put("totalRows", totalRows);
////        data.put("predictedDocuments", predictedDocuments);
////        data.put("documentsMigrated", documentsMigrated);
////        data.put("currentSpeed", currentSpeed);
////        data.put("completedTables", completedTables);
////        data.put("percent", Math.round(percent * 100) / 100.0);
////        data.put("message", String.format("Migrated %,d / %,d rows (%.1f%%)",
////            rowsMigrated, totalRows, percent));
////        data.put("timestamp", Instant.now().toString());
////        
////        sendMessage(data);
////        logger.debug("📈 Progress [{}]: {}/{} rows ({:.1f}%) @ {} rows/sec",
////            jobId, rowsMigrated, totalRows, percent, currentSpeed);
////    }
//    
////    public void sendOverallProgress(String jobId, long rowsMigrated, long totalRows,
////            long documentsMigrated, long predictedDocuments,
////            int currentSpeed, int completedTables) {
////        
////        
////
////double percent = predictedDocuments > 0 ? (documentsMigrated * 100.0 / predictedDocuments) : 0;
////
////Map<String, Object> data = new HashMap<>();
////data.put("type", "OVERALL_PROGRESS");
////data.put("jobId", jobId);
////
////// 🔥 ADD THESE TWO LINES - Frontend reads "migrated" and "total"
////data.put("migrated", documentsMigrated);      // This fixes the UI!
////data.put("total", predictedDocuments);        // This fixes the UI!
////
////data.put("rowsMigrated", rowsMigrated);
////data.put("totalRows", totalRows);
////data.put("predictedDocuments", predictedDocuments);
////data.put("documentsMigrated", documentsMigrated);
////data.put("currentSpeed", currentSpeed);
////data.put("completedTables", completedTables);
////data.put("percent", Math.round(percent * 100) / 100.0);
////data.put("message", String.format("Migrated %,d / %,d documents (%.1f%%)",
////documentsMigrated, predictedDocuments, percent));
////data.put("timestamp", Instant.now().toString());
////
////sendMessage(data);
////logger.info("✅ Sending: migrated={}, total={} (documents)",
////documentsMigrated, predictedDocuments);
////}
//    
//    
////    public void sendOverallProgress(String jobId, long rowsMigrated, long totalRows,
////            long documentsMigrated, long predictedDocuments,
////            int currentSpeed, int completedTables) {
////        
////        // 🔥 DYNAMIC BLOCKING: Detect if service is sending wrong row counts
////        if (rowsMigrated != documentsMigrated || totalRows != predictedDocuments) {
////            logger.warn("⚠️ MISMATCH DETECTED - Job: {} | Rows: {}/{} vs Documents: {}/{}",
////                       jobId, rowsMigrated, totalRows, documentsMigrated, predictedDocuments);
////            
////            // Always use document counts for frontend display
////            double percent = predictedDocuments > 0 ? (documentsMigrated * 100.0 / predictedDocuments) : 0;
////            
////            Map<String, Object> data = new HashMap<>();
////            data.put("type", "OVERALL_PROGRESS");
////            data.put("jobId", jobId);
////            
////            // 🔥 FORCE document counts to frontend
////            data.put("migrated", documentsMigrated);      // Document count
////            data.put("total", predictedDocuments);        // Document count
////            
////            // Keep original values for debugging (optional)
////            data.put("rowsMigrated", rowsMigrated);
////            data.put("totalRows", totalRows);
////            data.put("predictedDocuments", predictedDocuments);
////            data.put("documentsMigrated", documentsMigrated);
////            data.put("currentSpeed", currentSpeed);
////            data.put("completedTables", completedTables);
////            data.put("percent", Math.round(percent * 100) / 100.0);
////            data.put("message", String.format("Migrated %,d / %,d documents (%.1f%%)",
////                    documentsMigrated, predictedDocuments, percent));
////            data.put("timestamp", Instant.now().toString());
////            
////            sendMessage(data);
////            logger.info("✅ FORCED CORRECT VALUES - Job: {} | Documents: {}/{} ({}%)",
////                       jobId, documentsMigrated, predictedDocuments, String.format("%.1f", percent));
////            return;  // ⛔ Stop here, don't execute original logic
////        }
////        
////        // ✅ NORMAL FLOW: Only executed if row and document counts match
////        double percent = predictedDocuments > 0 ? (documentsMigrated * 100.0 / predictedDocuments) : 0;
////        
////        Map<String, Object> data = new HashMap<>();
////        data.put("type", "OVERALL_PROGRESS");
////        data.put("jobId", jobId);
////        
////        // Frontend reads "migrated" and "total"
////        data.put("migrated", documentsMigrated);      // This fixes the UI!
////        data.put("total", predictedDocuments);        // This fixes the UI!
////        
////        data.put("rowsMigrated", rowsMigrated);
////        data.put("totalRows", totalRows);
////        data.put("predictedDocuments", predictedDocuments);
////        data.put("documentsMigrated", documentsMigrated);
////        data.put("currentSpeed", currentSpeed);
////        data.put("completedTables", completedTables);
////        data.put("percent", Math.round(percent * 100) / 100.0);
////        data.put("message", String.format("Migrated %,d / %,d documents (%.1f%%)",
////                documentsMigrated, predictedDocuments, percent));
////        data.put("timestamp", Instant.now().toString());
////        
////        sendMessage(data);
////        logger.info("✅ Sending progress - Job: {} | Documents: {}/{} ({}%)",
////                   jobId, documentsMigrated, predictedDocuments, String.format("%.1f", percent));
////    }
//    
////    it is working with batches
////    public void sendOverallProgress(
////            String jobId,
////            long rowsMigrated,        // informational only
////            long totalRows,
////            long documentsMigrated,   // 🔥 PRIMARY COUNTER
////            long predictedDocuments,
////            int currentSpeed,
////            int completedTables) {
////
////        if (predictedDocuments <= 0) {
////            return;
////        }
////
////        double percent =
////                (documentsMigrated * 100.0) / predictedDocuments;
////
////        Map<String, Object> data = new HashMap<>();
////        data.put("type", "OVERALL_PROGRESS");
////        data.put("jobId", jobId);
////
////        // ✅ FRONTEND VALUES (DOCUMENT-BASED)
////        data.put("migrated", documentsMigrated);
////        data.put("total", predictedDocuments);
////        data.put("percent", Math.min(100.0, percent));
////
////        // ℹ️ Optional debug info
////        data.put("rowsMigrated", rowsMigrated);
////        data.put("totalRows", totalRows);
////        data.put("completedTables", completedTables);
////        data.put("timestamp", Instant.now().toString());
////
////        sendMessage(data);
////
//////        logger.info(
//////            "📊 OVERALL_PROGRESS - Job: {} | Documents: {}/{} ({}%)",
//////            jobId,
//////            documentsMigrated,
//////            predictedDocuments,
//////            String.format("%.1f", percent)
//////        );
////        
////        logger.info(
////                  "📊 OVERALL_PROGRESS - Job: {} | Documents: {}/{} ({}%)",
////                  jobId,
////                  documentsMigrated,
////                  predictedDocuments,
////                  String.format("%.1f",
////                      predictedDocuments > 0
////                          ? (documentsMigrated * 100.0 / predictedDocuments)
////                          : 0
////                  )
////              );
////
////        
////        
////    }
//    
//    public void sendOverallProgress(
//            String jobId,
//            long rowsMigrated,
//            long totalRows,
//            long documentsMigrated,
//            long predictedDocuments,
//            int currentSpeed,  // 🔥 NOW PROPERLY USED
//            int completedTables) {
//
//        if (predictedDocuments <= 0) {
//            logger.warn("⚠️ sendOverallProgress called with predictedDocuments={}, skipping", predictedDocuments);
//            return;
//        }
//
//        double percent = (documentsMigrated * 100.0) / predictedDocuments;
//      
//        // Cap at 100%
//        percent = Math.min(100.0, percent);
//
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "OVERALL_PROGRESS");
//        data.put("jobId", jobId);
//
//        // ✅ PRIMARY FRONTEND VALUES (DOCUMENT-BASED)
//        data.put("migrated", documentsMigrated);
//        data.put("total", predictedDocuments);
//        data.put("percent", Math.round(percent * 100) / 100.0); // Round to 2 decimal places
//      
//        // 🔥 FIX 1: INCLUDE SPEED IN MESSAGE
//        data.put("speed", currentSpeed);
//        data.put("currentSpeed", currentSpeed);  // Alias for compatibility
//        data.put("docsPerSecond", currentSpeed); // Another alias
//
//        // ℹ️ Additional debug/info fields
//        data.put("rowsMigrated", rowsMigrated);
//        data.put("totalRows", totalRows);
//        data.put("documentsMigrated", documentsMigrated);
//        data.put("predictedDocuments", predictedDocuments);
//        data.put("completedTables", completedTables);
//        data.put("timestamp", Instant.now().toString());
//      
//        // 🔥 FIX 2: HUMAN-READABLE MESSAGE WITH SPEED
//        String message;
//        if (currentSpeed > 0) {
//            message = String.format(
//                "Migrated %,d / %,d documents (%.1f%%) @ %,d docs/sec",
//                documentsMigrated, predictedDocuments, percent, currentSpeed
//            );
//        } else {
//            message = String.format(
//                "Migrated %,d / %,d documents (%.1f%%)",
//                documentsMigrated, predictedDocuments, percent
//            );
//        }
//        data.put("message", message);
//
//        sendMessage(data);
//
//        // 🔥 FIX 3: BETTER LOGGING WITH SPEED
//        logger.info(
//            "📊 OVERALL_PROGRESS - Job: {} | Docs: {}/{} ({}%) | Speed: {} docs/sec | Tables: {}",
//            jobId,
//            documentsMigrated,
//            predictedDocuments,
//            String.format("%.1f", percent),
//            currentSpeed,
//            completedTables
//        );
//    }
//
//
//    
//    
////    /**
////     * Send migration completed (5 params - backward compatible)
////     */
////    public void sendMigrationCompleted(String jobId, long rowsMigrated, long totalRows,
////                                      int totalTables, long durationSeconds, int averageSpeed) {
////        sendMigrationCompleted(jobId, rowsMigrated, totalRows, rowsMigrated, totalRows,
////                              totalTables, durationSeconds, averageSpeed);
////    }
//    
//    /**
//     * Send migration completed (7 params - with document counts)
//     */
//    public void sendMigrationCompleted(String jobId, long rowsMigrated, long totalRows,
//                                      long documentsMigrated, long predictedDocuments,
//                                      int totalTables, long durationSeconds, int averageSpeed) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "MIGRATION_COMPLETED");
//        data.put("jobId", jobId);
//        data.put("rowsMigrated", rowsMigrated);
//        data.put("totalRows", totalRows);
//        data.put("predictedDocuments", predictedDocuments);
//        data.put("documentsMigrated", documentsMigrated);
//        data.put("totalTables", totalTables);
//        data.put("durationSeconds", durationSeconds);
//        data.put("averageSpeed", averageSpeed);
//        data.put("percent", 100.0);
//        data.put("isComplete", true);
//        data.put("message", String.format("Migration completed: %,d rows → %,d documents in %d seconds (avg: %d rows/sec)",
//            rowsMigrated, documentsMigrated, durationSeconds, averageSpeed));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("✅ Completed [{}]: {} rows → {} docs in {}s @ {} rows/sec",
//            jobId, rowsMigrated, documentsMigrated, durationSeconds, averageSpeed);
//    }
//    
//    // ========== CUMULATIVE (MULTI-DATABASE) METHODS ==========
//    
//    /**
//     * Send cumulative initial total for multi-database migration
//     * This sets the GRAND TOTAL (sum of all databases)
//     */
//    public void sendCumulativeInitial(String jobId, long cumulativeTotalRows,
//                                     int totalDatabases, long predictedDocuments) {
//        // Store for tracking
//        cumulativeTotalByJob.put(jobId, cumulativeTotalRows);
//        cumulativeMigratedByJob.put(jobId, 0L);
//        totalDatabasesByJob.put(jobId, totalDatabases);
//        
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "CUMULATIVE_INITIAL");
//        data.put("jobId", jobId);
//        data.put("totalRows", cumulativeTotalRows);
//        data.put("cumulativeTotal", cumulativeTotalRows);
//        data.put("predictedDocuments", predictedDocuments);
//        data.put("totalDatabases", totalDatabases);
//        data.put("isCumulativeMigration", true);
//        data.put("message", String.format("Cumulative migration: %,d total rows across %d databases",
//            cumulativeTotalRows, totalDatabases));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("🎯 CUMULATIVE INITIAL [{}]: {} total rows across {} databases",
//            jobId, cumulativeTotalRows, totalDatabases);
//    }
//    
//    /**
//     * Send database switch notification
//     * Called when starting migration of a new database
//     */
//    public void sendDatabaseSwitch(String jobId, String databaseName, long databaseRows,
//                                  int databaseIndex, int totalDatabases) {
//        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, 0L);
//        Long cumulativeMigrated = cumulativeMigratedByJob.getOrDefault(jobId, 0L);
//        
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "DATABASE_SWITCH");
//        data.put("jobId", jobId);
//        data.put("database", databaseName);
//        data.put("databaseName", databaseName);
//        data.put("databaseRows", databaseRows);
//        data.put("totalRows", databaseRows);
//        data.put("databaseIndex", databaseIndex);
//        data.put("currentDatabaseIndex", databaseIndex);
//        data.put("totalDatabases", totalDatabases);
//        data.put("cumulativeTotal", cumulativeTotal);
//        data.put("cumulativeMigrated", cumulativeMigrated);
//        data.put("isCumulativeMigration", true);
//        data.put("message", String.format("Starting database [%d/%d]: %s (%,d rows)",
//            databaseIndex + 1, totalDatabases, databaseName, databaseRows));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("🔄 DATABASE SWITCH [{}]: Starting {} ({}/{}) - {} rows",
//            jobId, databaseName, databaseIndex + 1, totalDatabases, databaseRows);
//    }
//    
//    /**
//     * Send cumulative progress update
//     * Shows progress as X / GRAND_TOTAL (e.g., 3000/11000)
//     */
//    public void sendCumulativeProgress(String jobId, long currentDatabaseMigrated,
//                                      long cumulativeMigrated, int currentSpeed,
//                                      String currentDatabase) {
//        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, 0L);
//        cumulativeMigratedByJob.put(jobId, cumulativeMigrated);
//        
//        double percent = cumulativeTotal > 0 ? (cumulativeMigrated * 100.0 / cumulativeTotal) : 0;
//        
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "CUMULATIVE_PROGRESS");
//        data.put("jobId", jobId);
//        data.put("currentDatabaseMigrated", currentDatabaseMigrated);
//        data.put("cumulativeMigrated", cumulativeMigrated);
//        data.put("totalMigrated", cumulativeMigrated); // Alias for frontend compatibility
//        data.put("cumulativeTotal", cumulativeTotal);
//        data.put("total", cumulativeTotal); // Alias
//        data.put("currentSpeed", currentSpeed);
//        data.put("currentDatabase", currentDatabase);
//        data.put("percent", Math.round(percent * 100) / 100.0);
//        data.put("isCumulativeMigration", true);
//        data.put("message", String.format("Cumulative: %,d / %,d rows (%.1f%%) - Current: %s",
//            cumulativeMigrated, cumulativeTotal, percent, currentDatabase));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.debug("📊 CUMULATIVE PROGRESS [{}]: {}/{} ({:.1f}%) @ {} rows/sec - DB: {}",
//            jobId, cumulativeMigrated, cumulativeTotal, percent, currentSpeed, currentDatabase);
//    }
//    
//    /**
//     * Mark a database as completed within cumulative migration
//     */
//    public void markDatabaseCompleted(String jobId, String databaseName, long migratedRows) {
//        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, 0L);
//        Long cumulativeMigrated = cumulativeMigratedByJob.getOrDefault(jobId, 0L);
//        
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "DATABASE_COMPLETED");
//        data.put("jobId", jobId);
//        data.put("database", databaseName);
//        data.put("databaseName", databaseName);
//        data.put("migratedRows", migratedRows);
//        data.put("cumulativeMigrated", cumulativeMigrated);
//        data.put("cumulativeTotal", cumulativeTotal);
//        data.put("isCumulativeMigration", true);
//        data.put("message", String.format("Database %s completed: %,d rows migrated",
//            databaseName, migratedRows));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("✅ DATABASE COMPLETED [{}]: {} - {} rows (Cumulative: {}/{})",
//            jobId, databaseName, migratedRows, cumulativeMigrated, cumulativeTotal);
//    }
//    
//    /**
//     * Send cumulative migration completed
//     */
//    public void sendCumulativeCompleted(String jobId, long durationSeconds, int averageSpeed,
//                                       long cumulativeMigrated, long cumulativeTotal) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "CUMULATIVE_COMPLETED");
//        data.put("jobId", jobId);
//        data.put("cumulativeMigrated", cumulativeMigrated);
//        data.put("totalMigrated", cumulativeMigrated); // Alias
//        data.put("cumulativeTotal", cumulativeTotal);
//        data.put("total", cumulativeTotal); // Alias
//        data.put("durationSeconds", durationSeconds);
//        data.put("averageSpeed", averageSpeed);
//        data.put("totalDatabases", totalDatabasesByJob.getOrDefault(jobId, 0));
//        data.put("percent", 100.0);
//        data.put("isComplete", true);
//        data.put("isCumulativeMigration", true);
//        data.put("message", String.format("Cumulative migration completed: %,d / %,d rows in %d seconds (avg: %d rows/sec)",
//            cumulativeMigrated, cumulativeTotal, durationSeconds, averageSpeed));
//        data.put("timestamp", Instant.now().toString());
//        
//        // Clean up tracking maps
//        cumulativeMigratedByJob.remove(jobId);
//        cumulativeTotalByJob.remove(jobId);
//        totalDatabasesByJob.remove(jobId);
//        
//        sendMessage(data);
//        logger.info("🎉 CUMULATIVE COMPLETED [{}]: {}/{} rows in {}s @ {} rows/sec",
//            jobId, cumulativeMigrated, cumulativeTotal, durationSeconds, averageSpeed);
//    }
//    
//    /**
//     * Send cumulative completed (2 params - simplified)
//     */
//    public void sendCumulativeCompleted(String jobId, long cumulativeMigrated, int averageSpeed) {
//        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, cumulativeMigrated);
//        sendCumulativeCompleted(jobId, 0, averageSpeed, cumulativeMigrated, cumulativeTotal);
//    }
//    
//    /**
//     * Update cumulative migrated count (used by migration service)
//     */
//    public void updateCumulativeMigrated(String jobId, long cumulativeMigrated) {
//        cumulativeMigratedByJob.put(jobId, cumulativeMigrated);
//    }
//    
//    // ========== DOCUMENT-LEVEL CUMULATIVE METHODS ==========
//    
//    /**
//     * Send cumulative document progress (for frontend document count display)
//     */
//    public void sendCumulativeDocumentProgress(String jobId, long currentDbDocuments,
//                                              long cumulativeDocuments, long cumulativeTotalDocs,
//                                              String currentDatabase) {
//          
//           logger.info(
//                        "📤 SENDING DOC PROGRESS | jobId={} | currentDbDocs={} | cumulativeDocs={} | db={}",
//                        jobId, currentDbDocuments, cumulativeDocuments, currentDatabase
//                    );
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "CUMULATIVE_DOCUMENT_PROGRESS");
//        data.put("jobId", jobId);
//        data.put("currentDatabaseDocuments", currentDbDocuments);
//        data.put("cumulativeDocuments", cumulativeDocuments);
//        data.put("cumulativeTotalDocuments", cumulativeTotalDocs);
//        data.put("currentDatabase", currentDatabase);
//        data.put("isCumulativeMigration", true);
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//    }
//    
//    /**
//     * Send database document completed
//     */
//    public void sendDatabaseDocumentCompleted(String jobId, String databaseName,
//                                             long documentsCreated) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "DATABASE_DOCUMENT_COMPLETED");
//        data.put("jobId", jobId);
//        data.put("database", databaseName);
//        data.put("documentsCreated", documentsCreated);
//        data.put("isCumulativeMigration", true);
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//    }
//    
//    /**
//     * Send final cumulative document total
//     */
//    public void sendFinalCumulativeDocumentTotal(String jobId, long totalDocuments,
//                                                Map<String, Long> databaseBreakdown) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "FINAL_CUMULATIVE_DOCUMENT_TOTAL");
//        data.put("jobId", jobId);
//        data.put("totalDocuments", totalDocuments);
//        data.put("databaseBreakdown", databaseBreakdown);
//        data.put("isCumulativeMigration", true);
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("📊 FINAL DOCUMENT TOTAL [{}]: {} documents", jobId, totalDocuments);
//    }
//    
//    // ========== TABLE-LEVEL METHODS ==========
//    
//    /**
//     * Send table start notification (6 parameters - enhanced version)
//     */
//    public void sendTableStart(String jobId, String tableName, long tableRows,
//                              int currentTableIndex, int totalTables, String tableType) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "TABLE_START");
//        data.put("jobId", jobId);
//        data.put("tableName", tableName);
//        data.put("tableRows", tableRows);
//        data.put("tableIndex", currentTableIndex);
//        data.put("currentTableIndex", currentTableIndex); // Alias
//        data.put("totalTables", totalTables);
//        data.put("tableType", tableType);
//        data.put("message", String.format("Starting table [%d/%d]: %s (%,d rows, %s)",
//            currentTableIndex, totalTables, tableName, tableRows, tableType));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("📋 Table Start [{}]: {} ({}/{}, {}, {} rows)",
//            jobId, tableName, currentTableIndex, totalTables, tableType, tableRows);
//    }
//    
//    
//    
//    /**
//     * Send table start notification (4 parameters - backward compatible)
//     */
//    public void sendTableStart(String jobId, String tableName, long tableRows,
//                              int tableIndex, int totalTables) {
//        // Call the new method with default table type
//        sendTableStart(jobId, tableName, tableRows, tableIndex, totalTables, "STANDARD");
//    }
//    
//    /**
//     * Send table complete notification (7 parameters - enhanced version with detailed statistics)
//     */
//    public void sendTableComplete(String jobId, String tableName, long tableRows,
//                                 long documentsCreated, long totalRows,
//                                 long durationSeconds, int avgSpeed) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "TABLE_COMPLETE");
//        data.put("jobId", jobId);
//        data.put("tableName", tableName);
//        data.put("tableRows", tableRows);
//        data.put("rowsMigrated", tableRows); // Alias for backward compatibility
//        data.put("documentsCreated", documentsCreated);
//        data.put("totalRows", totalRows); // Usually same as tableRows for single table
//        data.put("durationSeconds", durationSeconds);
//        data.put("avgSpeed", avgSpeed);
//        data.put("message", String.format("Table %s completed: %,d rows → %,d documents in %d seconds (%d rows/sec)",
//            tableName, tableRows, documentsCreated, durationSeconds, avgSpeed));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("✅ Table Complete [{}]: {} - {} rows → {} docs in {}s @ {} rows/sec",
//            jobId, tableName, tableRows, documentsCreated, durationSeconds, avgSpeed);
//    }
//    
//    /**
//     * Send table complete notification (4 parameters - backward compatible)
//     */
//    public void sendTableComplete(String jobId, String tableName, long rowsMigrated,
//                                 long documentsCreated) {
//        // Call the new method with default values for duration and speed
//        sendTableComplete(jobId, tableName, rowsMigrated, documentsCreated,
//                         rowsMigrated, 0, 0);
//    }
//    
//    // ========== CDC UPDATE METHOD ==========
//    
//    /**
//     * Send CDC update (generic method for raw data)
//     */
//    public void sendCdcUpdate(Map<String, Object> data) {
//        if (!data.containsKey("timestamp")) {
//            data.put("timestamp", Instant.now().toString());
//        }
//        sendMessage(data);
//    }
//    
//    // ========== NETWORK MONITORING METHODS ==========
//    
//    /**
//     * Send network status update
//     */
//    public void sendNetworkStatus(String jobId, String status, String message, boolean isAvailable) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "NETWORK_STATUS");
//        data.put("jobId", jobId);
//        data.put("status", status);
//        data.put("message", message);
//        data.put("networkAvailable", isAvailable);
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("🌐 Network Status [{}]: {} - {}", jobId, status, message);
//    }
//    
//    /**
//     * Send network error
//     */
//    public void sendNetworkError(String jobId, String errorMessage, int consecutiveFailures) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "NETWORK_ERROR");
//        data.put("jobId", jobId);
//        data.put("error", errorMessage);
//        data.put("consecutiveFailures", consecutiveFailures);
//        data.put("message", "Network error: " + errorMessage + " (Failures: " + consecutiveFailures + ")");
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.error("🌐❌ Network Error [{}]: {} (failures: {})", jobId, errorMessage, consecutiveFailures);
//    }
//    
//    /**
//     * Send network recovery
//     */
//    public void sendNetworkRecovery(String jobId, String recoveryMessage, long downtimeMs) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "NETWORK_RECOVERY");
//        data.put("jobId", jobId);
//        data.put("message", recoveryMessage);
//        data.put("downtimeMs", downtimeMs);
//        data.put("networkAvailable", true);
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("🌐✅ Network Recovery [{}]: {} (downtime: {}ms)", jobId, recoveryMessage, downtimeMs);
//    }
//    
//    // ========== CHECKPOINT METHODS ==========
//    
//    /**
//     * Send checkpoint created
//     */
//    public void sendCheckpointCreated(String jobId, String checkpointKey, long offset,
//                                     long rowsProcessed, long totalRows) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "CHECKPOINT_CREATED");
//        data.put("jobId", jobId);
//        data.put("checkpointKey", checkpointKey);
//        data.put("offset", offset);
//        data.put("rowsProcessed", rowsProcessed);
//        data.put("totalRows", totalRows);
//        data.put("percent", totalRows > 0 ? (rowsProcessed * 100.0 / totalRows) : 0);
//        data.put("message", String.format("Checkpoint created at offset %,d (%,d/%,d rows)",
//            offset, rowsProcessed, totalRows));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("💾 Checkpoint Created [{}]: {} at offset {}, {}/{} rows",
//            jobId, checkpointKey, offset, rowsProcessed, totalRows);
//    }
//    
//    /**
//     * Send checkpoint saved
//     */
//    public void sendCheckpointSaved(String jobId, String checkpointKey, long offset,
//                                   long rowsProcessed, long totalRows) {
//        double percent = totalRows > 0 ? (rowsProcessed * 100.0 / totalRows) : 0;
//        
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "CHECKPOINT_SAVED");
//        data.put("jobId", jobId);
//        data.put("checkpointKey", checkpointKey);
//        data.put("offset", offset);
//        data.put("rowsProcessed", rowsProcessed);
//        data.put("totalRows", totalRows);
//        data.put("percent", Math.round(percent * 100) / 100.0);
//        data.put("message", String.format("Checkpoint saved: %,d/%,d rows (%.1f%%)",
//            rowsProcessed, totalRows, percent));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.debug("💾 Checkpoint Saved [{}]: {} - {}/{} rows ({:.1f}%)",
//            jobId, checkpointKey, rowsProcessed, totalRows, percent);
//    }
//    
//    /**
//     * Send checkpoint resumed
//     */
//    public void sendCheckpointResumed(String jobId, String checkpointKey, long offset,
//                                     long rowsProcessed, long totalRows) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "CHECKPOINT_RESUMED");
//        data.put("jobId", jobId);
//        data.put("checkpointKey", checkpointKey);
//        data.put("offset", offset);
//        data.put("rowsProcessed", rowsProcessed);
//        data.put("totalRows", totalRows);
//        data.put("isResuming", true);
//        data.put("message", String.format("Resuming from checkpoint: offset %,d (%,d/%,d rows already processed)",
//            offset, rowsProcessed, totalRows));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("🔄 Checkpoint Resumed [{}]: {} from offset {}, {}/{} rows already processed",
//            jobId, checkpointKey, offset, rowsProcessed, totalRows);
//    }
//    
//    // ========== RETRY METHODS ==========
//    
//    /**
//     * Send retry started
//     */
//    public void sendRetryStarted(String jobId, int retryCycle, int failedCount, int maxRetries) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "RETRY_STARTED");
//        data.put("jobId", jobId);
//        data.put("retryCycle", retryCycle);
//        data.put("failedCount", failedCount);
//        data.put("maxRetries", maxRetries);
//        data.put("message", String.format("Retry cycle %d/%d started for %d failed documents",
//            retryCycle, maxRetries, failedCount));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("🔄 Retry Started [{}]: Cycle {}/{} for {} failed documents",
//            jobId, retryCycle, maxRetries, failedCount);
//    }
//    
//    /**
//     * Send retry progress
//     */
//    public void sendRetryProgress(String jobId, int retryCycle, int retriedCount,
//                                 int successCount, int remainingCount) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "RETRY_PROGRESS");
//        data.put("jobId", jobId);
//        data.put("retryCycle", retryCycle);
//        data.put("retriedCount", retriedCount);
//        data.put("successCount", successCount);
//        data.put("remainingCount", remainingCount);
//        data.put("successRate", retriedCount > 0 ? (successCount * 100.0 / retriedCount) : 0);
//        data.put("message", String.format("Retry cycle %d: %d/%d succeeded, %d remaining",
//            retryCycle, successCount, retriedCount, remainingCount));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("🔄 Retry Progress [{}]: Cycle {} - {}/{} succeeded, {} remaining",
//            jobId, retryCycle, successCount, retriedCount, remainingCount);
//    }
//    
//    /**
//     * Send retry completed
//     */
//    public void sendRetryCompleted(String jobId, int totalCycles, int totalSuccess,
//                                  int totalFailed, int permanentlyFailed) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "RETRY_COMPLETED");
//        data.put("jobId", jobId);
//        data.put("totalCycles", totalCycles);
//        data.put("totalSuccess", totalSuccess);
//        data.put("totalFailed", totalFailed);
//        data.put("permanentlyFailed", permanentlyFailed);
//        data.put("message", String.format("Retry completed: %d cycles, %d succeeded, %d permanently failed",
//            totalCycles, totalSuccess, permanentlyFailed));
//        data.put("timestamp", Instant.now().toString());
//        
//        sendMessage(data);
//        logger.info("✅ Retry Completed [{}]: {} cycles, {} succeeded, {} permanently failed",
//            jobId, totalCycles, totalSuccess, permanentlyFailed);
//    }
//    
//    // ========== INTERNAL HELPER ==========
//    
////    private void sendMessage(Map<String, Object> data) {
////        try {
////            messagingTemplate.convertAndSend(TOPIC, data);
////            logger.trace("📤 WebSocket message sent: {}", data.get("type"));
////        } catch (Exception e) {
////            logger.error("❌ Failed to send WebSocket message: {}", e.getMessage());
////        }
////    }
//    
// // 🔥 ONLY METHOD YOU MUST CHANGE
////    private void sendMessage(Map<String, Object> data) {
////        try {
////            String jobId = (String) data.get("jobId");
////            if (jobId == null) return;
////
////            long now = System.currentTimeMillis();
////            Long last = lastSentTime.get(jobId);
////
////            // 🔥 THROTTLE WEBSOCKET MESSAGES
////            if (last != null && now - last < WS_THROTTLE_MS) {
////                return; // DROP MESSAGE (prevents heap overflow)
////            }
////
////            lastSentTime.put(jobId, now);
////            messagingTemplate.convertAndSend(TOPIC, data);
////
////        } catch (Exception e) {
////            logger.error("❌ Failed to send WebSocket message: {}", e.getMessage());
////        }
////    }
//    
////    public void sendMessage(Map<String, Object> message) {
////        try {
////            messagingTemplate.convertAndSend("/topic/migration-progress", message);
////            logger.info("📤 [WS] Message sent: {}", message.get("type"));
////        } catch (Exception e) {
////            logger.error("❌ Failed to send WebSocket message: {}", e.getMessage(), e);
////        }
////    }
//    public void sendMessage(Map<String, Object> message) {
//        try {
//            messagingTemplate.convertAndSend("/topic/migration-progress", message);
//
//            // 🔥 PRINT FULL MESSAGE CONTENT
//            logger.info("📤 [WS] Message sent: {}", message);
//
//        } catch (Exception e) {
//            logger.error("❌ Failed to send WebSocket message", e);
//        }
//    }
//
//    
////    public void sendInitialTotalWithPrediction(String jobId, long totalRows, long predictedDocs, int totalTables) {
////        try {
////            Map<String, Object> message = new HashMap<>();
////            message.put("jobId", jobId);
////            message.put("type", "INITIAL_TOTAL_WITH_PREDICTION");
////            message.put("totalRows", totalRows);           // MySQL rows: 10010
////            message.put("predictedDocuments", predictedDocs); // Couchbase docs: ~6903
////            message.put("totalTables", totalTables);       // 7 tables
////            message.put("timestamp", System.currentTimeMillis());
////            
////            messagingTemplate.convertAndSend("/topic/migration-progress", message);
////            
////            logger.info("📤 [WS] INITIAL_TOTAL_WITH_PREDICTION: {} rows → {} docs ({} tables)",
////                    totalRows, predictedDocs, totalTables);
////        } catch (Exception e) {
////            logger.error("❌ Failed to send initial total with prediction: {}", e.getMessage(), e);
////        }
////    }
//    
////    it is working with batch size
////    public void sendInitialTotalWithPrediction(String jobId, long totalRows, long predictedDocs, int totalTables) {
////        try {
////            Map<String, Object> message = new HashMap<>();
////            message.put("jobId", jobId);
////            message.put("type", "INITIAL_TOTAL_WITH_PREDICTION");
////            message.put("totalRows", totalRows);
////            message.put("predictedDocuments", predictedDocs);
////            message.put("totalTables", totalTables);
////            message.put("timestamp", System.currentTimeMillis());
////            
////            messagingTemplate.convertAndSend("/topic/migration-progress", message);
////            
////            logger.info("📤 [WS] INITIAL_TOTAL_WITH_PREDICTION: {} rows → {} docs ({} tables)",
////                    totalRows, predictedDocs, totalTables);
////        } catch (Exception e) {
////            logger.error("❌ Failed to send initial total with prediction: {}", e.getMessage());
////        }
////    }
//    
//    public void sendInitialTotalWithPrediction(String jobId, long totalRows, long predictedDocs, int totalTables) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "INITIAL_TOTAL_WITH_PREDICTION");
//        data.put("jobId", jobId);
//      
//        // MySQL source info
//        data.put("totalRows", totalRows);
//        data.put("totalTables", totalTables);
//      
//        // Couchbase prediction
//        data.put("predictedDocuments", predictedDocs);
//        data.put("total", predictedDocs);  // Frontend reads this
//      
//        // Reduction ratio
//        double reductionRatio = totalRows > 0 ? (double) totalRows / predictedDocs : 1.0;
//        data.put("reductionRatio", String.format("%.1fx", reductionRatio));
//      
//        data.put("message", String.format(
//            "Found %,d MySQL rows → %,d predicted Couchbase documents (%.1fx reduction) across %d tables",
//            totalRows, predictedDocs, reductionRatio, totalTables
//        ));
//        data.put("timestamp", Instant.now().toString());
//      
//        sendMessage(data);
//      
//        logger.info("📊 INITIAL_TOTAL_WITH_PREDICTION - Job: {} | {} rows → {} docs ({} tables)",
//            jobId, totalRows, predictedDocs, totalTables);
//    }
//    
// // Add this method to WebSocketProgressService class
//    public void sendProgressUpdate(String jobId, long migratedRows, long totalRows) {
//        try {
//            double percentage = totalRows > 0 ? ((double) migratedRows / totalRows) * 100 : 0;
//            
//            Map<String, Object> data = new HashMap<>();
//            data.put("type", "PROGRESS_UPDATE");
//            data.put("jobId", jobId);
//            data.put("migratedRows", migratedRows);
//            data.put("totalRows", totalRows);
//            data.put("percentage", String.format("%.2f", percentage));
//            data.put("message", String.format("Progress: %,d/%,d rows (%.2f%%)",
//                      migratedRows, totalRows, percentage));
//            data.put("timestamp", Instant.now().toString());
//            
//            sendMessage(data);
//            logger.info("📊 Progress Update [{}]: {}/{} rows ({}%)",
//                       jobId, migratedRows, totalRows, String.format("%.2f", percentage));
//        } catch (Exception e) {
//            logger.error("❌ Failed to send progress update for job {}: {}", jobId, e.getMessage());
//        }
//    }
//    
//    
//    
//    public void sendSpeedUpdate(String jobId, int currentSpeed, long documentsMigrated, long predictedDocuments) {
//        Map<String, Object> data = new HashMap<>();
//        data.put("type", "SPEED_UPDATE");
//        data.put("jobId", jobId);
//        data.put("speed", currentSpeed);
//        data.put("currentSpeed", currentSpeed);
//        data.put("docsPerSecond", currentSpeed);
//        data.put("documentsMigrated", documentsMigrated);
//        data.put("predictedDocuments", predictedDocuments);
//        data.put("timestamp", Instant.now().toString());
//      
//        sendMessage(data);
//      
//        logger.debug("⚡ SPEED_UPDATE - Job: {} | {} docs/sec", jobId, currentSpeed);
//    }
//    
//    public void sendFinalProgress(Map<String, Object> payload) {
//        messagingTemplate.convertAndSend(
//            "/topic/migration-progress",
//            payload
//        );
//        
//        
//    }
//
//
//    
//
//    
//    
//
//    
//}















package com.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import com.dto.MigrationProgressDTO;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class WebSocketProgressService {

    private static final Logger logger = LoggerFactory.getLogger(WebSocketProgressService.class);

    @Autowired
    private SimpMessagingTemplate messagingTemplate;

    private static final String TOPIC = "/topic/migration-progress";

   
    private final Map<String, Long> cumulativeMigratedByJob = new ConcurrentHashMap<>();
    private final Map<String, Long> cumulativeTotalByJob = new ConcurrentHashMap<>();
    private final Map<String, Integer> totalDatabasesByJob = new ConcurrentHashMap<>();

    
    private final Map<String, Long> lastSentTime = new ConcurrentHashMap<>();
    private static final long WS_THROTTLE_MS = 3000;

    
    public void sendStatus(String jobId, String status, String message) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", status);
        data.put("jobId", jobId);
        data.put("status", status);
        data.put("message", message);
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.debug(" Status [{}]: {} - {}", jobId, status, message);
    }

    
    public void sendError(String jobId, String errorMessage) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "ERROR");
        data.put("jobId", jobId);
        data.put("status", "ERROR");
        data.put("error", errorMessage);
        data.put("message", "Error: " + errorMessage);
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.error(" Error [{}]: {}", jobId, errorMessage);
    }

    
    public void sendInitialTotal(String jobId, long totalRows, int totalTables) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "INITIAL_TOTAL");
        data.put("jobId", jobId);
        data.put("totalRows", totalRows);
        data.put("totalTables", totalTables);
        data.put("message", String.format("Found %,d rows across %d tables", totalRows, totalTables));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Initial Total [{}]: {} rows, {} tables", jobId, totalRows, totalTables);
    }

    
    public void sendOverallProgress(
            String jobId,
            long rowsMigrated,
            long totalRows,
            long documentsMigrated,
            long predictedDocuments,
            int currentSpeed,
            int completedTables,
            int totalTables) {

        if (predictedDocuments <= 0) {
            logger.warn(" sendOverallProgress: predictedDocuments={}, skipping", predictedDocuments);
            return;
        }

        double percent = (documentsMigrated * 100.0) / predictedDocuments;
        percent = Math.min(100.0, percent);

        Map<String, Object> data = new HashMap<>();
        data.put("type", "OVERALL_PROGRESS");
        data.put("jobId", jobId);

        
        data.put("migrated", documentsMigrated);
        data.put("total", predictedDocuments);
        data.put("percent", Math.round(percent * 100) / 100.0);

        
        data.put("totalRows", totalRows);
        data.put("rowsMigrated", rowsMigrated);

        
        data.put("documentsMigrated", documentsMigrated);
        data.put("predictedDocuments", predictedDocuments);

        
        data.put("completedTables", completedTables);
        data.put("totalTables", totalTables);

       
        data.put("speed", currentSpeed);
        data.put("currentSpeed", currentSpeed);
        data.put("docsPerSecond", currentSpeed);

        data.put("timestamp", Instant.now().toString());

        
        String message;
        if (currentSpeed > 0) {
            message = String.format(
                    "Tables %d/%d | Docs %,d/%,d (%.1f%%) @ %,d docs/sec | Rows %,d/%,d",
                    completedTables, totalTables,
                    documentsMigrated, predictedDocuments, percent, currentSpeed,
                    rowsMigrated, totalRows
            );
        } else {
            message = String.format(
                    "Tables %d/%d | Docs %,d/%,d (%.1f%%) | Rows %,d/%,d",
                    completedTables, totalTables,
                    documentsMigrated, predictedDocuments, percent,
                    rowsMigrated, totalRows
            );
        }
        data.put("message", message);

        sendMessage(data);

        logger.info(" OVERALL_PROGRESS - Job: {} | Tables: {}/{} | Docs: {}/{} ({}%) | Rows: {}/{} | Speed: {} docs/sec",
                jobId,
                completedTables, totalTables,
                documentsMigrated, predictedDocuments, String.format("%.1f", percent),
                rowsMigrated, totalRows,
                currentSpeed
        );
    }

   
    public void sendOverallProgress(
            String jobId,
            long rowsMigrated,
            long totalRows,
            long documentsMigrated,
            long predictedDocuments,
            int currentSpeed,
            int completedTables) {
       
        sendOverallProgress(jobId, rowsMigrated, totalRows,
                documentsMigrated, predictedDocuments,
                currentSpeed, completedTables, 0);
    }

   
    public void sendMigrationCompleted(String jobId, long rowsMigrated, long totalRows,
                                       long documentsMigrated, long predictedDocuments,
                                       int totalTables, long durationSeconds, int averageSpeed) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "MIGRATION_COMPLETED");
        data.put("jobId", jobId);
        data.put("rowsMigrated", rowsMigrated);
        data.put("totalRows", totalRows);
        data.put("predictedDocuments", predictedDocuments);
        data.put("documentsMigrated", documentsMigrated);
        data.put("totalTables", totalTables);
        data.put("durationSeconds", durationSeconds);
        data.put("averageSpeed", averageSpeed);
        data.put("percent", 100.0);
        data.put("isComplete", true);
        data.put("message", String.format("Migration completed: %,d rows → %,d documents in %d seconds (avg: %d rows/sec)",
                rowsMigrated, documentsMigrated, durationSeconds, averageSpeed));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Completed [{}]: {} rows → {} docs in {}s @ {} rows/sec",
                jobId, rowsMigrated, documentsMigrated, durationSeconds, averageSpeed);
    }

    
    public void sendCumulativeInitial(String jobId, long cumulativeTotalRows,
                                      int totalDatabases, long predictedDocuments) {
        cumulativeTotalByJob.put(jobId, cumulativeTotalRows);
        cumulativeMigratedByJob.put(jobId, 0L);
        totalDatabasesByJob.put(jobId, totalDatabases);

        Map<String, Object> data = new HashMap<>();
        data.put("type", "CUMULATIVE_INITIAL");
        data.put("jobId", jobId);
        data.put("totalRows", cumulativeTotalRows);
        data.put("cumulativeTotal", cumulativeTotalRows);
        data.put("predictedDocuments", predictedDocuments);
        data.put("totalDatabases", totalDatabases);
        data.put("isCumulativeMigration", true);
        data.put("message", String.format("Cumulative migration: %,d total rows across %d databases",
                cumulativeTotalRows, totalDatabases));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" CUMULATIVE INITIAL [{}]: {} total rows across {} databases",
                jobId, cumulativeTotalRows, totalDatabases);
    }

   
    public void sendDatabaseSwitch(String jobId, String databaseName, long databaseRows,
                                   int databaseIndex, int totalDatabases) {
        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, 0L);
        Long cumulativeMigrated = cumulativeMigratedByJob.getOrDefault(jobId, 0L);

        Map<String, Object> data = new HashMap<>();
        data.put("type", "DATABASE_SWITCH");
        data.put("jobId", jobId);
        data.put("database", databaseName);
        data.put("databaseName", databaseName);
        data.put("databaseRows", databaseRows);
        data.put("totalRows", databaseRows);
        data.put("databaseIndex", databaseIndex);
        data.put("currentDatabaseIndex", databaseIndex);
        data.put("totalDatabases", totalDatabases);
        data.put("cumulativeTotal", cumulativeTotal);
        data.put("cumulativeMigrated", cumulativeMigrated);
        data.put("isCumulativeMigration", true);
        data.put("message", String.format("Starting database [%d/%d]: %s (%,d rows)",
                databaseIndex + 1, totalDatabases, databaseName, databaseRows));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" DATABASE SWITCH [{}]: Starting {} ({}/{}) - {} rows",
                jobId, databaseName, databaseIndex + 1, totalDatabases, databaseRows);
    }

  
    public void sendCumulativeProgress(String jobId, long currentDatabaseMigrated,
                                       long cumulativeMigrated, int currentSpeed,
                                       String currentDatabase) {
        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, 0L);
        cumulativeMigratedByJob.put(jobId, cumulativeMigrated);

        double percent = cumulativeTotal > 0 ? (cumulativeMigrated * 100.0 / cumulativeTotal) : 0;

        Map<String, Object> data = new HashMap<>();
        data.put("type", "CUMULATIVE_PROGRESS");
        data.put("jobId", jobId);
        data.put("currentDatabaseMigrated", currentDatabaseMigrated);
        data.put("cumulativeMigrated", cumulativeMigrated);
        data.put("totalMigrated", cumulativeMigrated);
        data.put("cumulativeTotal", cumulativeTotal);
        data.put("total", cumulativeTotal);
        data.put("currentSpeed", currentSpeed);
        data.put("speed", currentSpeed);
        data.put("currentDatabase", currentDatabase);
        data.put("percent", Math.round(percent * 100) / 100.0);
        data.put("isCumulativeMigration", true);
        data.put("message", String.format("Cumulative: %,d / %,d rows (%.1f%%) @ %d/sec - Current: %s",
                cumulativeMigrated, cumulativeTotal, percent, currentSpeed, currentDatabase));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.debug(" CUMULATIVE PROGRESS [{}]: {}/{} ({:.1f}%) @ {} rows/sec - DB: {}",
                jobId, cumulativeMigrated, cumulativeTotal, percent, currentSpeed, currentDatabase);
    }

    
    public void markDatabaseCompleted(String jobId, String databaseName, long migratedRows) {
        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, 0L);
        Long cumulativeMigrated = cumulativeMigratedByJob.getOrDefault(jobId, 0L);

        Map<String, Object> data = new HashMap<>();
        data.put("type", "DATABASE_COMPLETED");
        data.put("jobId", jobId);
        data.put("database", databaseName);
        data.put("databaseName", databaseName);
        data.put("migratedRows", migratedRows);
        data.put("cumulativeMigrated", cumulativeMigrated);
        data.put("cumulativeTotal", cumulativeTotal);
        data.put("isCumulativeMigration", true);
        data.put("message", String.format("Database %s completed: %,d rows migrated",
                databaseName, migratedRows));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" DATABASE COMPLETED [{}]: {} - {} rows (Cumulative: {}/{})",
                jobId, databaseName, migratedRows, cumulativeMigrated, cumulativeTotal);
    }

   
    public void sendCumulativeCompleted(String jobId, long durationSeconds, int averageSpeed,
                                        long cumulativeMigrated, long cumulativeTotal) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "CUMULATIVE_COMPLETED");
        data.put("jobId", jobId);
        data.put("cumulativeMigrated", cumulativeMigrated);
        data.put("totalMigrated", cumulativeMigrated);
        data.put("cumulativeTotal", cumulativeTotal);
        data.put("total", cumulativeTotal);
        data.put("durationSeconds", durationSeconds);
        data.put("averageSpeed", averageSpeed);
        data.put("totalDatabases", totalDatabasesByJob.getOrDefault(jobId, 0));
        data.put("percent", 100.0);
        data.put("isComplete", true);
        data.put("isCumulativeMigration", true);
        data.put("message", String.format("Cumulative migration completed: %,d / %,d rows in %d seconds (avg: %d rows/sec)",
                cumulativeMigrated, cumulativeTotal, durationSeconds, averageSpeed));
        data.put("timestamp", Instant.now().toString());

        
        cumulativeMigratedByJob.remove(jobId);
        cumulativeTotalByJob.remove(jobId);
        totalDatabasesByJob.remove(jobId);

        sendMessage(data);
        logger.info("🎉 CUMULATIVE COMPLETED [{}]: {}/{} rows in {}s @ {} rows/sec",
                jobId, cumulativeMigrated, cumulativeTotal, durationSeconds, averageSpeed);
    }

   
    public void sendCumulativeCompleted(String jobId, long cumulativeMigrated, int averageSpeed) {
        Long cumulativeTotal = cumulativeTotalByJob.getOrDefault(jobId, cumulativeMigrated);
        sendCumulativeCompleted(jobId, 0, averageSpeed, cumulativeMigrated, cumulativeTotal);
    }

    
    public void updateCumulativeMigrated(String jobId, long cumulativeMigrated) {
        cumulativeMigratedByJob.put(jobId, cumulativeMigrated);
    }

   
    public void sendCumulativeDocumentProgress(String jobId, long currentDbDocuments,
                                               long cumulativeDocuments, long cumulativeTotalDocs,
                                               String currentDatabase) {
        logger.info("📤 SENDING DOC PROGRESS | jobId={} | currentDbDocs={} | cumulativeDocs={} | db={}",
                jobId, currentDbDocuments, cumulativeDocuments, currentDatabase);

        Map<String, Object> data = new HashMap<>();
        data.put("type", "CUMULATIVE_DOCUMENT_PROGRESS");
        data.put("jobId", jobId);
        data.put("currentDatabaseDocuments", currentDbDocuments);
        data.put("cumulativeDocuments", cumulativeDocuments);
        data.put("cumulativeTotalDocuments", cumulativeTotalDocs);
        data.put("currentDatabase", currentDatabase);
        data.put("isCumulativeMigration", true);
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
    }

    
    public void sendDatabaseDocumentCompleted(String jobId, String databaseName, long documentsCreated) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "DATABASE_DOCUMENT_COMPLETED");
        data.put("jobId", jobId);
        data.put("database", databaseName);
        data.put("documentsCreated", documentsCreated);
        data.put("isCumulativeMigration", true);
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
    }

   
    public void sendFinalCumulativeDocumentTotal(String jobId, long totalDocuments,
                                                 Map<String, Long> databaseBreakdown) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "FINAL_CUMULATIVE_DOCUMENT_TOTAL");
        data.put("jobId", jobId);
        data.put("totalDocuments", totalDocuments);
        data.put("databaseBreakdown", databaseBreakdown);
        data.put("isCumulativeMigration", true);
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info("📊 FINAL DOCUMENT TOTAL [{}]: {} documents", jobId, totalDocuments);
    }

    
    public void sendTableStart(String jobId, String tableName, long tableRows,
                               int currentTableIndex, int totalTables, String tableType) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "TABLE_START");
        data.put("jobId", jobId);
        data.put("tableName", tableName);
        data.put("tableRows", tableRows);
        data.put("tableIndex", currentTableIndex);
        data.put("currentTableIndex", currentTableIndex);
        data.put("totalTables", totalTables);
        data.put("tableType", tableType);
        data.put("message", String.format("Starting table [%d/%d]: %s (%,d rows, %s)",
                currentTableIndex, totalTables, tableName, tableRows, tableType));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Table Start [{}]: {} ({}/{}, {}, {} rows)",
                jobId, tableName, currentTableIndex, totalTables, tableType, tableRows);
    }

   
    public void sendTableStart(String jobId, String tableName, long tableRows,
                               int tableIndex, int totalTables) {
        sendTableStart(jobId, tableName, tableRows, tableIndex, totalTables, "STANDARD");
    }

    
    public void sendTableComplete(String jobId, String tableName, long tableRows,
                                  long documentsCreated, long totalRows,
                                  long durationSeconds, int avgSpeed) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "TABLE_COMPLETE");
        data.put("jobId", jobId);
        data.put("tableName", tableName);
        data.put("tableRows", tableRows);
        data.put("rowsMigrated", tableRows);
        data.put("documentsCreated", documentsCreated);
        data.put("totalRows", totalRows);
        data.put("durationSeconds", durationSeconds);
        data.put("avgSpeed", avgSpeed);
        data.put("speed", avgSpeed);
        data.put("message", String.format("Table %s completed: %,d rows → %,d documents in %d seconds (%d rows/sec)",
                tableName, tableRows, documentsCreated, durationSeconds, avgSpeed));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Table Complete [{}]: {} - {} rows → {} docs in {}s @ {} rows/sec",
                jobId, tableName, tableRows, documentsCreated, durationSeconds, avgSpeed);
    }

   
    public void sendTableComplete(String jobId, String tableName, long rowsMigrated, long documentsCreated) {
        sendTableComplete(jobId, tableName, rowsMigrated, documentsCreated, rowsMigrated, 0, 0);
    }

   
   
    public void sendCdcUpdate(Map<String, Object> data) {
        if (!data.containsKey("timestamp")) {
            data.put("timestamp", Instant.now().toString());
        }
       
        logger.info(" WebSocketProgressService.sendCdcUpdate() called");
        logger.info("    Data received: {}", data);
       
        sendMessage(data);
        logger.info("sendMessage() called successfully");
    }

   

    public void sendNetworkStatus(String jobId, String status, String message, boolean isAvailable) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "NETWORK_STATUS");
        data.put("jobId", jobId);
        data.put("status", status);
        data.put("message", message);
        data.put("networkAvailable", isAvailable);
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Network Status [{}]: {} - {}", jobId, status, message);
    }

    public void sendNetworkError(String jobId, String errorMessage, int consecutiveFailures) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "NETWORK_ERROR");
        data.put("jobId", jobId);
        data.put("error", errorMessage);
        data.put("consecutiveFailures", consecutiveFailures);
        data.put("message", "Network error: " + errorMessage + " (Failures: " + consecutiveFailures + ")");
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.error(" Network Error [{}]: {} (failures: {})", jobId, errorMessage, consecutiveFailures);
    }

    public void sendNetworkRecovery(String jobId, String recoveryMessage, long downtimeMs) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "NETWORK_RECOVERY");
        data.put("jobId", jobId);
        data.put("message", recoveryMessage);
        data.put("downtimeMs", downtimeMs);
        data.put("networkAvailable", true);
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Network Recovery [{}]: {} (downtime: {}ms)", jobId, recoveryMessage, downtimeMs);
    }

    

    public void sendCheckpointCreated(String jobId, String checkpointKey, long offset,
                                      long rowsProcessed, long totalRows) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "CHECKPOINT_CREATED");
        data.put("jobId", jobId);
        data.put("checkpointKey", checkpointKey);
        data.put("offset", offset);
        data.put("rowsProcessed", rowsProcessed);
        data.put("totalRows", totalRows);
        data.put("percent", totalRows > 0 ? (rowsProcessed * 100.0 / totalRows) : 0);
        data.put("message", String.format("Checkpoint created at offset %,d (%,d/%,d rows)",
                offset, rowsProcessed, totalRows));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Checkpoint Created [{}]: {} at offset {}, {}/{} rows",
                jobId, checkpointKey, offset, rowsProcessed, totalRows);
    }

    public void sendCheckpointSaved(String jobId, String checkpointKey, long offset,
                                    long rowsProcessed, long totalRows) {
        double percent = totalRows > 0 ? (rowsProcessed * 100.0 / totalRows) : 0;

        Map<String, Object> data = new HashMap<>();
        data.put("type", "CHECKPOINT_SAVED");
        data.put("jobId", jobId);
        data.put("checkpointKey", checkpointKey);
        data.put("offset", offset);
        data.put("rowsProcessed", rowsProcessed);
        data.put("totalRows", totalRows);
        data.put("percent", Math.round(percent * 100) / 100.0);
        data.put("message", String.format("Checkpoint saved: %,d/%,d rows (%.1f%%)",
                rowsProcessed, totalRows, percent));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.debug("💾 Checkpoint Saved [{}]: {} - {}/{} rows ({:.1f}%)",
                jobId, checkpointKey, rowsProcessed, totalRows, percent);
    }

    public void sendCheckpointResumed(String jobId, String checkpointKey, long offset,
                                      long rowsProcessed, long totalRows) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "CHECKPOINT_RESUMED");
        data.put("jobId", jobId);
        data.put("checkpointKey", checkpointKey);
        data.put("offset", offset);
        data.put("rowsProcessed", rowsProcessed);
        data.put("totalRows", totalRows);
        data.put("isResuming", true);
        data.put("message", String.format("Resuming from checkpoint: offset %,d (%,d/%,d rows already processed)",
                offset, rowsProcessed, totalRows));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Checkpoint Resumed [{}]: {} from offset {}, {}/{} rows already processed",
                jobId, checkpointKey, offset, rowsProcessed, totalRows);
    }

   

    public void sendRetryStarted(String jobId, int retryCycle, int failedCount, int maxRetries) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "RETRY_STARTED");
        data.put("jobId", jobId);
        data.put("retryCycle", retryCycle);
        data.put("failedCount", failedCount);
        data.put("maxRetries", maxRetries);
        data.put("message", String.format("Retry cycle %d/%d started for %d failed documents",
                retryCycle, maxRetries, failedCount));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Retry Started [{}]: Cycle {}/{} for {} failed documents",
                jobId, retryCycle, maxRetries, failedCount);
    }

    public void sendRetryProgress(String jobId, int retryCycle, int retriedCount,
                                  int successCount, int remainingCount) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "RETRY_PROGRESS");
        data.put("jobId", jobId);
        data.put("retryCycle", retryCycle);
        data.put("retriedCount", retriedCount);
        data.put("successCount", successCount);
        data.put("remainingCount", remainingCount);
        data.put("successRate", retriedCount > 0 ? (successCount * 100.0 / retriedCount) : 0);
        data.put("message", String.format("Retry cycle %d: %d/%d succeeded, %d remaining",
                retryCycle, successCount, retriedCount, remainingCount));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Retry Progress [{}]: Cycle {} - {}/{} succeeded, {} remaining",
                jobId, retryCycle, successCount, retriedCount, remainingCount);
    }

    public void sendRetryCompleted(String jobId, int totalCycles, int totalSuccess,
                                   int totalFailed, int permanentlyFailed) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "RETRY_COMPLETED");
        data.put("jobId", jobId);
        data.put("totalCycles", totalCycles);
        data.put("totalSuccess", totalSuccess);
        data.put("totalFailed", totalFailed);
        data.put("permanentlyFailed", permanentlyFailed);
        data.put("message", String.format("Retry completed: %d cycles, %d succeeded, %d permanently failed",
                totalCycles, totalSuccess, permanentlyFailed));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Retry Completed [{}]: {} cycles, {} succeeded, {} permanently failed",
                jobId, totalCycles, totalSuccess, permanentlyFailed);
    }

   

    public void sendInitialTotalWithPrediction(String jobId, long totalRows, long predictedDocs, int totalTables) {
        Map<String, Object> data = new HashMap<>();
        data.put("type", "INITIAL_TOTAL_WITH_PREDICTION");
        data.put("jobId", jobId);
        data.put("totalRows", totalRows);
        data.put("predictedDocuments", predictedDocs);
        data.put("totalTables", totalTables);
        data.put("timestamp", System.currentTimeMillis());

        sendMessage(data);

        logger.info("INITIAL_TOTAL_WITH_PREDICTION: {} rows → {} docs ({} tables)",
                totalRows, predictedDocs, totalTables);
    }

    public void sendProgressUpdate(String jobId, long migratedRows, long totalRows) {
        double percentage = totalRows > 0 ? ((double) migratedRows / totalRows) * 100 : 0;

        Map<String, Object> data = new HashMap<>();
        data.put("type", "PROGRESS_UPDATE");
        data.put("jobId", jobId);
        data.put("migratedRows", migratedRows);
        data.put("totalRows", totalRows);
        data.put("percentage", String.format("%.2f", percentage));
        data.put("message", String.format("Progress: %,d/%,d rows (%.2f%%)",
                migratedRows, totalRows, percentage));
        data.put("timestamp", Instant.now().toString());

        sendMessage(data);
        logger.info(" Progress Update [{}]: {}/{} rows ({}%)",
                jobId, migratedRows, totalRows, String.format("%.2f", percentage));
    }

    public void sendFinalProgress(Map<String, Object> payload) {
        sendMessage(payload);
    }
   
   
   
   
 
    public void sendSameAsSourceBatchProgress(String mainJobId,
                                              long batchDisplay,
                                              long totalPredictedDocs,
                                              long rowsMigrated,
                                              long totalRows,
                                              int tablesCompleted,
                                              int totalTables,
                                              int speed) {
       
        double percent = (batchDisplay * 100.0) / totalPredictedDocs;
        percent = Math.min(100.0, percent);
       
        Map<String, Object> data = new HashMap<>();
        data.put("type", "OVERALL_PROGRESS");
        data.put("jobId", mainJobId);
       
        
        data.put("migrated", batchDisplay);
        data.put("total", totalPredictedDocs);
        data.put("percent", Math.round(percent * 100) / 100.0);
       
        
        data.put("totalRows", totalRows);
        data.put("rowsMigrated", rowsMigrated);
       
        
        data.put("documentsMigrated", batchDisplay);
        data.put("predictedDocuments", totalPredictedDocs);
       
      
        data.put("completedTables", tablesCompleted);
        data.put("totalTables", totalTables);
       
       
        data.put("speed", speed);
        data.put("currentSpeed", speed);
        data.put("docsPerSecond", speed);
       
        data.put("timestamp", Instant.now().toString());
       
        
        String message;
        if (speed > 0) {
            message = String.format(
                "Tables %d/%d | Docs %,d/%,d (%.1f%%) @ %,d docs/sec | Rows %,d/%,d",
                tablesCompleted, totalTables,
                batchDisplay, totalPredictedDocs, percent, speed,
                rowsMigrated, totalRows
            );
        } else {
            message = String.format(
                "Tables %d/%d | Docs %,d/%,d (%.1f%%) | Rows %,d/%,d",
                tablesCompleted, totalTables,
                batchDisplay, totalPredictedDocs, percent,
                rowsMigrated, totalRows
            );
        }
        data.put("message", message);
       
        sendMessage(data);
       
        logger.info(" SAME_AS_SOURCE BATCH PROGRESS - Job: {} | Tables: {}/{} | Docs: {}/{} ({}%) | Rows: {}/{} | Speed: {} docs/sec",
                mainJobId,
                tablesCompleted, totalTables,
                batchDisplay, totalPredictedDocs, String.format("%.1f", percent),
                rowsMigrated, totalRows,
                speed
        );
    }
   
   

  
   
    public void sendMessage(Map<String, Object> message) {
        try {
            messagingTemplate.convertAndSend(TOPIC, message);
            logger.info(" [WS] Message sent - Type: {}, Full message: {}",
                       message.get("type"), message); 
        } catch (Exception e) {
            logger.error(" Failed to send WebSocket message: {}", e.getMessage(), e);
        }
    }
}