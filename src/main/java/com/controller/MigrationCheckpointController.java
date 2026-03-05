package com.controller;

import com.dto.MigrationCheckpointEntity;
import com.service.MigrationCheckpointService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/migration/checkpoints")
@CrossOrigin(origins = "*")
public class MigrationCheckpointController {

    private final MigrationCheckpointService checkpointService;

    public MigrationCheckpointController(MigrationCheckpointService checkpointService) {
        this.checkpointService = checkpointService;
    }

    /**
     * Get all checkpoints
     * GET /api/migration/checkpoints
     */
    @GetMapping
    public ResponseEntity<Map<String, Object>> getAllCheckpoints() {
        List<MigrationCheckpointEntity> checkpoints = checkpointService.findAll();
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("count", checkpoints.size());
        response.put("checkpoints", checkpoints.stream()
                .map(this::toCheckpointInfo)
                .collect(Collectors.toList()));
        
        return ResponseEntity.ok(response);
    }

    /**
     * Get checkpoint by transfer ID
     * GET /api/migration/checkpoints/{transferId}
     */
    @GetMapping("/{transferId}")
    public ResponseEntity<Map<String, Object>> getCheckpoint(@PathVariable String transferId) {
        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);
        
        if (checkpoint == null) {
            return ResponseEntity.notFound().build();
        }
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("checkpoint", toDetailedInfo(checkpoint));
        
        return ResponseEntity.ok(response);
    }

    /**
     * Get all in-progress checkpoints
     * GET /api/migration/checkpoints/in-progress
     */
    @GetMapping("/in-progress")
    public ResponseEntity<Map<String, Object>> getInProgressCheckpoints() {
        List<MigrationCheckpointEntity> checkpoints = checkpointService.findAllInProgress();
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("count", checkpoints.size());
        response.put("checkpoints", checkpoints.stream()
                .map(this::toCheckpointInfo)
                .collect(Collectors.toList()));
        
        return ResponseEntity.ok(response);
    }

    /**
     * Get checkpoint statistics
     * GET /api/migration/checkpoints/stats
     */
    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getCheckpointStats() {
        MigrationCheckpointService.CheckpointStats stats = checkpointService.getStats();
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("stats", Map.of(
            "total", stats.total,
            "inProgress", stats.inProgress,
            "completed", stats.completed,
            "failed", stats.failed
        ));
        
        return ResponseEntity.ok(response);
    }

    /**
     * Delete checkpoint
     * DELETE /api/migration/checkpoints/{transferId}
     */
    @DeleteMapping("/{transferId}")
    public ResponseEntity<Map<String, Object>> deleteCheckpoint(@PathVariable String transferId) {
        MigrationCheckpointEntity checkpoint = checkpointService.findByTransferId(transferId);
        
        if (checkpoint == null) {
            return ResponseEntity.notFound().build();
        }
        
        checkpointService.deleteCheckpoint(transferId);
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", "Checkpoint deleted successfully");
        
        return ResponseEntity.ok(response);
    }

    /**
     * Clear all checkpoints
     * POST /api/migration/checkpoints/clear-all
     */
    @PostMapping("/clear-all")
    public ResponseEntity<Map<String, Object>> clearAllCheckpoints() {
        checkpointService.clearAll();
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", "All checkpoints cleared");
        
        return ResponseEntity.ok(response);
    }

    // Helper methods
    private Map<String, Object> toCheckpointInfo(MigrationCheckpointEntity cp) {
        Map<String, Object> info = new HashMap<>();
        info.put("transferId", cp.getTransferId());
        info.put("jobId", cp.getJobId());
        info.put("database", cp.getDatabase());
        info.put("tableName", cp.getTableName());
        info.put("status", cp.getStatus());
        info.put("totalRows", cp.getTotalRows());
        info.put("rowsMigrated", cp.getRowsMigrated());
        info.put("documentsMigrated", cp.getDocumentsMigrated());
        info.put("progress", String.format("%.2f%%", cp.getProgressPercentage()));
        info.put("currentOffset", cp.getCurrentOffset());
        info.put("speed", String.format("%.2f rows/sec", cp.getSpeed()));
        info.put("networkRetries", cp.getNetworkRetryCount());
        info.put("startTime", cp.getStartTime());
        info.put("lastUpdateTime", cp.getLastUpdateTime());
        return info;
    }

    private Map<String, Object> toDetailedInfo(MigrationCheckpointEntity cp) {
        Map<String, Object> info = toCheckpointInfo(cp);
        info.put("remainingRows", cp.getRemainingRows());
        info.put("bucket", cp.getBucket());
        info.put("scope", cp.getScope());
        info.put("collection", cp.getCollection());
        info.put("lastNetworkFailure", cp.getLastNetworkFailure());
        return info;
    }
}
