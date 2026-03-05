package com.service;

import org.springframework.stereotype.Component;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class SameAsSourceBatchTracker {
    
    private static final Logger logger = LoggerFactory.getLogger(SameAsSourceBatchTracker.class);
    
    
    private final ConcurrentHashMap<String, DatabaseMigrationProgress> databaseProgressMap = new ConcurrentHashMap<>();
    
    public static class DatabaseMigrationProgress {
        private final AtomicLong totalDocsMigrated = new AtomicLong(0);
        private final long totalPredictedDocs;
        private final long totalRows;
        private int tablesCompleted = 0;
        private final int totalTables;
        private long lastBatchSent = 0;
        private int lastSpeed = 0;
        private final AtomicLong lastDocumentUpdateTime = new AtomicLong(System.currentTimeMillis());
        
        public DatabaseMigrationProgress(long totalPredictedDocs, long totalRows, int totalTables) {
            this.totalPredictedDocs = totalPredictedDocs;
            this.totalRows = totalRows;
            this.totalTables = totalTables;
        }
        
        public synchronized BatchUpdateResult addDocsMigrated(long docs, int currentSpeed) {
            long currentTotal = totalDocsMigrated.addAndGet(docs);
            this.lastSpeed = currentSpeed;
            lastDocumentUpdateTime.set(System.currentTimeMillis());
            
            logger.info(" BATCH TRACKER INTERNAL: Adding {} docs, current total: {}, predicted: {}", 
                       docs, currentTotal, totalPredictedDocs);
            
           
            long currentBatch = (currentTotal / 500) * 500;
            
          
            if (currentBatch > 0 && currentBatch > lastBatchSent) {
                lastBatchSent = currentBatch;
                logger.info(" BATCH TRACKER INTERNAL: Sending update for batch: {}", currentBatch);
                return new BatchUpdateResult(true, currentBatch, currentTotal);
            }
            
           
            if (currentTotal >= totalPredictedDocs && lastBatchSent < totalPredictedDocs) {
                lastBatchSent = totalPredictedDocs;
                logger.info(" BATCH TRACKER INTERNAL: Sending final update: {}", totalPredictedDocs);
                return new BatchUpdateResult(true, totalPredictedDocs, currentTotal);
            }
            
            logger.info(" BATCH TRACKER INTERNAL: No update needed - current: {}, last sent: {}", 
                       currentTotal, lastBatchSent);
            return new BatchUpdateResult(false, 0, currentTotal);
        }
        
        public void incrementTablesCompleted() {
            tablesCompleted++;
            logger.info(" BATCH TRACKER INTERNAL: Table completed: {}/{}", tablesCompleted, totalTables);
        }
        
        public long getCurrentTotal() {
            return totalDocsMigrated.get();
        }
        
        public long getTotalPredictedDocs() { return totalPredictedDocs; }
        public long getTotalRows() { return totalRows; }
        public int getTablesCompleted() { return tablesCompleted; }
        public int getTotalTables() { return totalTables; }
        public int getLastSpeed() { return lastSpeed; }
        public long getLastDocumentUpdateTime() { return lastDocumentUpdateTime.get(); }
    }
    
    public static class BatchUpdateResult {
        private final boolean shouldUpdate;
        private final long batchDisplay;
        private final long actualTotal;
        
        public BatchUpdateResult(boolean shouldUpdate, long batchDisplay, long actualTotal) {
            this.shouldUpdate = shouldUpdate;
            this.batchDisplay = batchDisplay;
            this.actualTotal = actualTotal;
        }
        
        public boolean shouldUpdate() { return shouldUpdate; }
        public long getBatchDisplay() { return batchDisplay; }
        public long getActualTotal() { return actualTotal; }
    }
    
    public void initializeDatabaseProgress(String databaseName, long totalPredictedDocs, long totalRows, int totalTables) {
        DatabaseMigrationProgress progress = new DatabaseMigrationProgress(totalPredictedDocs, totalRows, totalTables);
        databaseProgressMap.put(databaseName, progress);
        logger.info(" Batch tracker initialized for database {}: {} docs, {} rows, {} tables", 
                   databaseName, totalPredictedDocs, totalRows, totalTables);
    }
    
    public DatabaseMigrationProgress getDatabaseProgress(String databaseName) {
        DatabaseMigrationProgress progress = databaseProgressMap.get(databaseName);
        if (progress == null) {
            logger.warn(" No batch tracker found for database: {}", databaseName);
        }
        return progress;
    }
    
    public BatchUpdateResult addDocsMigrated(String databaseName, long docs, int speed) {
        DatabaseMigrationProgress progress = databaseProgressMap.get(databaseName);
        if (progress != null) {
            logger.info(" BATCH TRACKER: Adding {} docs to database {}, speed: {}", docs, databaseName, speed);
            BatchUpdateResult result = progress.addDocsMigrated(docs, speed);
            logger.info(" BATCH TRACKER: Result - shouldUpdate: {}, batchDisplay: {}, actualTotal: {}", 
                       result.shouldUpdate(), result.getBatchDisplay(), result.getActualTotal());
            return result;
        } else {
            logger.warn(" BATCH TRACKER: No progress found for database: {}", databaseName);
            return new BatchUpdateResult(false, 0, 0);
        }
    }
    
    public void tableCompleted(String databaseName) {
        DatabaseMigrationProgress progress = databaseProgressMap.get(databaseName);
        if (progress != null) {
            progress.incrementTablesCompleted();
            logger.info(" Table completed for database {}: {}/{} tables", 
                       databaseName, progress.getTablesCompleted(), progress.getTotalTables());
        } else {
            logger.warn(" Cannot increment table count - no tracker for database: {}", databaseName);
        }
    }
    
    public void removeProgress(String databaseName) {
        DatabaseMigrationProgress removed = databaseProgressMap.remove(databaseName);
        if (removed != null) {
            logger.info(" Batch tracker removed for database: {}, final total: {}/{}", 
                       databaseName, removed.getCurrentTotal(), removed.getTotalPredictedDocs());
        } else {
            logger.info(" No batch tracker to remove for database: {}", databaseName);
        }
    }
    
    
    public boolean hasDatabaseTracking(String databaseName) {
        boolean hasTracking = databaseProgressMap.containsKey(databaseName);
        logger.info(" BATCH TRACKER CHECK: Database {} has tracking: {}", databaseName, hasTracking);
        return hasTracking;
    }
    
    
    public void listTrackedDatabases() {
        logger.info(" BATCH TRACKER - Currently tracking {} databases:", databaseProgressMap.size());
        for (String db : databaseProgressMap.keySet()) {
            DatabaseMigrationProgress progress = databaseProgressMap.get(db);
            logger.info("   - {}: {}/{} docs, {}/{} tables", 
                       db, progress.getCurrentTotal(), progress.getTotalPredictedDocs(),
                       progress.getTablesCompleted(), progress.getTotalTables());
        }
    }
}









