package com.service;

import com.dto.MigrationCheckpointEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * In-memory checkpoint service for MariaDB to Couchbase migration
 * Checkpoints are stored in RAM and lost on application restart
 */
@Service
public class MigrationCheckpointService {
    
    private static final Logger logger = LoggerFactory.getLogger(MigrationCheckpointService.class);
    
    // ⚠️ IN-MEMORY STORAGE - Lost on restart
    private final Map<String, MigrationCheckpointEntity> checkpointStore = new ConcurrentHashMap<>();
    
    /**
     * Create a new checkpoint
     */
    public void createCheckpoint(MigrationCheckpointEntity checkpoint) {
        checkpointStore.put(checkpoint.getTransferId(), checkpoint);
        logger.info("💾 Checkpoint created: {} (table: {})", 
                   checkpoint.getTransferId(), checkpoint.getTableName());
    }
    
    /**
     * Update existing checkpoint
     */
    public void updateCheckpoint(MigrationCheckpointEntity checkpoint) {
        checkpoint.setLastUpdateTime(LocalDateTime.now());
        checkpointStore.put(checkpoint.getTransferId(), checkpoint);
        
        logger.debug("💾 Checkpoint updated: {} ({}/{} rows, {:.2f}%)",
                    checkpoint.getTransferId(),
                    checkpoint.getRowsMigrated(),
                    checkpoint.getTotalRows(),
                    checkpoint.getProgressPercentage());
    }
    
    /**
     * Find checkpoint by transfer ID
     */
    public MigrationCheckpointEntity findByTransferId(String transferId) {
        MigrationCheckpointEntity checkpoint = checkpointStore.get(transferId);
        if (checkpoint != null) {
            logger.debug("📖 Checkpoint loaded: {}", transferId);
        } else {
            logger.debug("🔍 Checkpoint not found: {}", transferId);
        }
        return checkpoint;
    }
    
    /**
     * Find checkpoint by job ID and table name
     */
    public MigrationCheckpointEntity findByJobAndTable(String jobId, String tableName) {
        String transferId = jobId + "_" + tableName;
        return findByTransferId(transferId);
    }
    
    /**
     * Find all checkpoints for a specific job
     */
    public List<MigrationCheckpointEntity> findByJobId(String jobId) {
        return checkpointStore.values().stream()
                .filter(cp -> jobId.equals(cp.getJobId()))
                .collect(Collectors.toList());
    }
    
    /**
     * Find all in-progress checkpoints
     */
    public List<MigrationCheckpointEntity> findAllInProgress() {
        return checkpointStore.values().stream()
                .filter(cp -> "IN_PROGRESS".equals(cp.getStatus()))
                .collect(Collectors.toList());
    }
    
    /**
     * Find all completed checkpoints
     */
    public List<MigrationCheckpointEntity> findAllCompleted() {
        return checkpointStore.values().stream()
                .filter(cp -> "COMPLETED".equals(cp.getStatus()))
                .collect(Collectors.toList());
    }
    
    /**
     * Find all failed checkpoints
     */
    public List<MigrationCheckpointEntity> findAllFailed() {
        return checkpointStore.values().stream()
                .filter(cp -> cp.getStatus() != null && cp.getStatus().startsWith("FAILED"))
                .collect(Collectors.toList());
    }
    
    /**
     * Get all checkpoints
     */
    public List<MigrationCheckpointEntity> findAll() {
        return new ArrayList<>(checkpointStore.values());
    }
    
    /**
     * Mark checkpoint as completed
     */
    public void markCompleted(String transferId) {
        MigrationCheckpointEntity checkpoint = checkpointStore.get(transferId);
        if (checkpoint != null) {
            checkpoint.setStatus("COMPLETED");
            checkpoint.setLastUpdateTime(LocalDateTime.now());
            updateCheckpoint(checkpoint);
            logger.info("✅ Checkpoint marked COMPLETED: {}", transferId);
        }
    }
    
    /**
     * Mark checkpoint as failed
     */
    public void markFailed(String transferId, String errorMessage) {
        MigrationCheckpointEntity checkpoint = checkpointStore.get(transferId);
        if (checkpoint != null) {
            checkpoint.setStatus("FAILED: " + errorMessage);
            checkpoint.setLastUpdateTime(LocalDateTime.now());
            updateCheckpoint(checkpoint);
            logger.error("❌ Checkpoint marked FAILED: {} - {}", transferId, errorMessage);
        }
    }
    
    /**
     * Delete checkpoint
     */
    public void deleteCheckpoint(String transferId) {
        MigrationCheckpointEntity removed = checkpointStore.remove(transferId);
        if (removed != null) {
            logger.info("🗑️ Checkpoint deleted: {}", transferId);
        } else {
            logger.debug("🔍 Checkpoint not found for deletion: {}", transferId);
        }
    }
    
    /**
     * Delete all checkpoints for a job
     */
    public void deleteCheckpointsForJob(String jobId) {
        List<String> toDelete = checkpointStore.values().stream()
                .filter(cp -> jobId.equals(cp.getJobId()))
                .map(MigrationCheckpointEntity::getTransferId)
                .collect(Collectors.toList());
        
        toDelete.forEach(checkpointStore::remove);
        logger.info("🗑️ Deleted {} checkpoints for job: {}", toDelete.size(), jobId);
    }
    
    /**
     * Clear all checkpoints
     */
    public void clearAll() {
        int count = checkpointStore.size();
        checkpointStore.clear();
        logger.info("🧹 Cleared all {} checkpoints from memory", count);
    }
    
    /**
     * Get checkpoint statistics
     */
    public CheckpointStats getStats() {
        List<MigrationCheckpointEntity> all = new ArrayList<>(checkpointStore.values());
        long inProgress = all.stream().filter(cp -> "IN_PROGRESS".equals(cp.getStatus())).count();
        long completed = all.stream().filter(cp -> "COMPLETED".equals(cp.getStatus())).count();
        long failed = all.stream().filter(cp -> cp.getStatus() != null && cp.getStatus().startsWith("FAILED")).count();
        
        return new CheckpointStats(all.size(), inProgress, completed, failed);
    }
    
    /**
     * Record network failure for a checkpoint
     */
    public void recordNetworkFailure(String transferId) {
        MigrationCheckpointEntity checkpoint = checkpointStore.get(transferId);
        if (checkpoint != null) {
            checkpoint.incrementNetworkRetry();
            updateCheckpoint(checkpoint);
            logger.warn("⚠️ Network failure recorded for {}: {} retries", 
                       transferId, checkpoint.getNetworkRetryCount());
        }
    }
    
    // Inner class for statistics
    public static class CheckpointStats {
        public final long total;
        public final long inProgress;
        public final long completed;
        public final long failed;
        
        public CheckpointStats(long total, long inProgress, long completed, long failed) {
            this.total = total;
            this.inProgress = inProgress;
            this.completed = completed;
            this.failed = failed;
        }
        
        @Override
        public String toString() {
            return String.format("CheckpointStats{total=%d, inProgress=%d, completed=%d, failed=%d}",
                    total, inProgress, completed, failed);
        }
    }
}