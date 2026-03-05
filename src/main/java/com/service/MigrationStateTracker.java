

package com.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class MigrationStateTracker {
    private static final Logger logger = LoggerFactory.getLogger(MigrationStateTracker.class);

    
    private final Map<String, TableMigrationState> tableMigrationStates = new ConcurrentHashMap<>();
    
   
    private final Map<String, Set<String>> migratedRows = new ConcurrentHashMap<>();
    
  
    private final Map<String, Set<String>> pendingDeletions = new ConcurrentHashMap<>();
    
    
    private final Map<String, Set<String>> rowsToSkip = new ConcurrentHashMap<>();
    
  
    private final Map<String, Set<String>> rowsDeleted = new ConcurrentHashMap<>();

    public enum MigrationStatus {
        NOT_STARTED,
        IN_PROGRESS,
        COMPLETED
    }

    public static class TableMigrationState {
        private MigrationStatus status;
        private long totalRows;
        private long migratedRows;
        private Date startTime;
        private Date endTime;

        public TableMigrationState() {
            this.status = MigrationStatus.NOT_STARTED;
            this.totalRows = 0;
            this.migratedRows = 0;
        }

        public MigrationStatus getStatus() { return status; }
        public void setStatus(MigrationStatus status) { this.status = status; }
        public long getTotalRows() { return totalRows; }
        public void setTotalRows(long totalRows) { this.totalRows = totalRows; }
        public long getMigratedRows() { return migratedRows; }
        public void setMigratedRows(long migratedRows) { this.migratedRows = migratedRows; }
        public Date getStartTime() { return startTime; }
        public void setStartTime(Date startTime) { this.startTime = startTime; }
        public Date getEndTime() { return endTime; }
        public void setEndTime(Date endTime) { this.endTime = endTime; }
    }

    public void startMigration(String database, String tableName, long totalRows) {
        String key = database + "." + tableName;
        
        TableMigrationState state = new TableMigrationState();
        state.setStatus(MigrationStatus.IN_PROGRESS);
        state.setTotalRows(totalRows);
        state.setStartTime(new Date());
        
        tableMigrationStates.put(key, state);
        migratedRows.put(key, ConcurrentHashMap.newKeySet());
        pendingDeletions.put(key, ConcurrentHashMap.newKeySet());
        rowsToSkip.put(key, ConcurrentHashMap.newKeySet());        
        rowsDeleted.put(key, ConcurrentHashMap.newKeySet());       
        
        logger.info(" Migration tracking started for {}: {} total rows", key, totalRows);
    }

    public void markRowMigrated(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        
        Set<String> migrated = migratedRows.get(key);
        if (migrated != null) {
            migrated.add(rowId);
            
            TableMigrationState state = tableMigrationStates.get(key);
            if (state != null) {
                state.setMigratedRows(migrated.size());
            }
        }
    }

    public void markRowsMigrated(String database, String tableName, Collection<String> rowIds) {
        String key = database + "." + tableName;
        
        Set<String> migrated = migratedRows.get(key);
        if (migrated != null) {
            migrated.addAll(rowIds);
            
            TableMigrationState state = tableMigrationStates.get(key);
            if (state != null) {
                state.setMigratedRows(migrated.size());
            }
        }
    }

    public boolean isRowMigrated(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        
        Set<String> migrated = migratedRows.get(key);
        return migrated != null && migrated.contains(rowId);
    }

    public boolean isMigrationInProgress(String database, String tableName) {
        String key = database + "." + tableName;
        
        TableMigrationState state = tableMigrationStates.get(key);
        return state != null && state.getStatus() == MigrationStatus.IN_PROGRESS;
    }

    public boolean isMigrationCompleted(String database, String tableName) {
        String key = database + "." + tableName;
        
        TableMigrationState state = tableMigrationStates.get(key);
        return state != null && state.getStatus() == MigrationStatus.COMPLETED;
    }

    public void completeMigration(String database, String tableName) {
        String key = database + "." + tableName;
        
        TableMigrationState state = tableMigrationStates.get(key);
        if (state != null) {
            state.setStatus(MigrationStatus.COMPLETED);
            state.setEndTime(new Date());
            
            logger.info(" Migration completed for {}: {} rows migrated", 
                key, state.getMigratedRows());
        }
    }

    public void markPendingDeletion(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        
        Set<String> pending = pendingDeletions.get(key);
        if (pending != null) {
            pending.add(rowId);
            logger.info(" Marked {} for pending deletion in {}", rowId, key);
        }
    }

    public boolean isPendingDeletion(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        
        Set<String> pending = pendingDeletions.get(key);
        return pending != null && pending.contains(rowId);
    }

    public void removePendingDeletion(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        
        Set<String> pending = pendingDeletions.get(key);
        if (pending != null) {
            pending.remove(rowId);
        }
    }

   
    public void markForSkip(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        rowsToSkip.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(rowId);
        logger.info(" Marked {}.{} for skip during migration", key, rowId);
    }

    
    public boolean shouldSkipRow(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        return rowsToSkip.getOrDefault(key, Collections.emptySet()).contains(rowId);
    }

   
    public void markRowDeleted(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        rowsDeleted.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(rowId);
        logger.info(" Marked {}.{} as deleted during migration", key, rowId);
    }

    
    public boolean wasRowDeleted(String database, String tableName, String rowId) {
        String key = database + "." + tableName;
        return rowsDeleted.getOrDefault(key, Collections.emptySet()).contains(rowId);
    }

  
    public Set<String> getRowsToSkip(String database, String tableName) {
        String key = database + "." + tableName;
        Set<String> rows = rowsToSkip.get(key);
        return rows != null ? new HashSet<>(rows) : new HashSet<>();
    }

   
    public Set<String> getRowsDeleted(String database, String tableName) {
        String key = database + "." + tableName;
        Set<String> rows = rowsDeleted.get(key);
        return rows != null ? new HashSet<>(rows) : new HashSet<>();
    }

   
    public Map<String, Object> getMigrationStats(String database, String tableName) {
        String key = database + "." + tableName;
        Map<String, Object> stats = new HashMap<>();
        
        TableMigrationState state = tableMigrationStates.get(key);
        if (state != null) {
            stats.put("status", state.getStatus());
            stats.put("totalRows", state.getTotalRows());
            stats.put("migratedRows", state.getMigratedRows());
            stats.put("startTime", state.getStartTime());
            stats.put("endTime", state.getEndTime());
        }
        
        Set<String> migratedSet = migratedRows.getOrDefault(key, Collections.emptySet());
        Set<String> pendingSet = pendingDeletions.getOrDefault(key, Collections.emptySet());
        Set<String> skipSet = rowsToSkip.getOrDefault(key, Collections.emptySet());
        Set<String> deletedSet = rowsDeleted.getOrDefault(key, Collections.emptySet());
        
        stats.put("migratedCount", migratedSet.size());
        stats.put("pendingDeletionsCount", pendingSet.size());
        stats.put("skipCount", skipSet.size());
        stats.put("deletedDuringMigrationCount", deletedSet.size());
        
        return stats;
    }

    public TableMigrationState getMigrationState(String database, String tableName) {
        String key = database + "." + tableName;
        return tableMigrationStates.get(key);
    }

    public double getMigrationProgress(String database, String tableName) {
        String key = database + "." + tableName;
        
        TableMigrationState state = tableMigrationStates.get(key);
        if (state == null || state.getTotalRows() == 0) {
            return 0.0;
        }
        
        return (state.getMigratedRows() * 100.0) / state.getTotalRows();
    }

    public void clearMigrationTracking(String database, String tableName) {
        String key = database + "." + tableName;
        
        tableMigrationStates.remove(key);
        migratedRows.remove(key);
        pendingDeletions.remove(key);
        rowsToSkip.remove(key);        
        rowsDeleted.remove(key);       
        
        logger.info(" Cleared migration tracking for {}", key);
    }
    
    public boolean isRowDeleted(String database, String tableName, String rowId) {
        return wasRowDeleted(database, tableName, rowId);
    }

    public Set<String> getPendingDeletions(String database, String tableName) {
        String key = database + "." + tableName;
        
        Set<String> pending = pendingDeletions.get(key);
        return pending != null ? new HashSet<>(pending) : new HashSet<>();
    }
    
 
    public void rollbackMigration(String database, String table, String rowId) {
        String key = database + "." + table + "." + rowId;
        migratedRows.remove(key);
        logger.debug("Rolled back migration tracking for {}", key);
    }
}








