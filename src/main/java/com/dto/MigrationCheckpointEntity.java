package com.dto;

import java.time.LocalDateTime;


public class MigrationCheckpointEntity {
    
    private String transferId;
    private String jobId;
    private String database;
    private String tableName;
    
    // Migration progress
    private long currentOffset;
    private long batchSize;
    private long totalRows;
    private long rowsMigrated;
    private long documentsMigrated;
    
    // Status tracking
    private String status; // IN_PROGRESS, COMPLETED, FAILED
    private LocalDateTime startTime;
    private LocalDateTime lastUpdateTime;
    
    // Additional metadata
    private String bucket;
    private String scope;
    private String collection;
    
    // Network retry info
    private int networkRetryCount;
    private LocalDateTime lastNetworkFailure;
    
    // Constructors
    public MigrationCheckpointEntity() {
        this.startTime = LocalDateTime.now();
        this.lastUpdateTime = LocalDateTime.now();
        this.networkRetryCount = 0;
    }
    
    public MigrationCheckpointEntity(String jobId, String database, String tableName) {
        this();
        this.jobId = jobId;
        this.database = database;
        this.tableName = tableName;
        this.transferId = generateTransferId(jobId, tableName);
        this.status = "IN_PROGRESS";
    }
    
    // Generate transfer ID
    private String generateTransferId(String jobId, String tableName) {
        return jobId + "_" + tableName;
    }
    
    // Calculate progress percentage
    public double getProgressPercentage() {
        if (totalRows == 0) return 0.0;
        return (rowsMigrated * 100.0) / totalRows;
    }
    
    // Calculate remaining rows
    public long getRemainingRows() {
        return totalRows - rowsMigrated;
    }
    
    // Calculate speed (rows per second)
    public double getSpeed() {
        if (startTime == null || lastUpdateTime == null) return 0.0;
        
        long elapsed = java.time.Duration.between(startTime, lastUpdateTime).toMillis();
        if (elapsed == 0) return 0.0;
        
        return (rowsMigrated * 1000.0) / elapsed;
    }
    
    // Increment network retry counter
    public void incrementNetworkRetry() {
        this.networkRetryCount++;
        this.lastNetworkFailure = LocalDateTime.now();
    }
    
    // Update progress
    public void updateProgress(long offset, long rowsMigrated, long documentsMigrated) {
        this.currentOffset = offset;
        this.rowsMigrated = rowsMigrated;
        this.documentsMigrated = documentsMigrated;
        this.lastUpdateTime = LocalDateTime.now();
    }
    
    // Getters and Setters
    public String getTransferId() {
        return transferId;
    }
    
    public void setTransferId(String transferId) {
        this.transferId = transferId;
    }
    
    public String getJobId() {
        return jobId;
    }
    
    public void setJobId(String jobId) {
        this.jobId = jobId;
    }
    
    public String getDatabase() {
        return database;
    }
    
    public void setDatabase(String database) {
        this.database = database;
    }
    
    public String getTableName() {
        return tableName;
    }
    
    public void setTableName(String tableName) {
        this.tableName = tableName;
    }
    
    public long getCurrentOffset() {
        return currentOffset;
    }
    
    public void setCurrentOffset(long currentOffset) {
        this.currentOffset = currentOffset;
    }
    
    public long getBatchSize() {
        return batchSize;
    }
    
    public void setBatchSize(long batchSize) {
        this.batchSize = batchSize;
    }
    
    public long getTotalRows() {
        return totalRows;
    }
    
    public void setTotalRows(long totalRows) {
        this.totalRows = totalRows;
    }
    
    public long getRowsMigrated() {
        return rowsMigrated;
    }
    
    public void setRowsMigrated(long rowsMigrated) {
        this.rowsMigrated = rowsMigrated;
    }
    
    public long getDocumentsMigrated() {
        return documentsMigrated;
    }
    
    public void setDocumentsMigrated(long documentsMigrated) {
        this.documentsMigrated = documentsMigrated;
    }
    
    public String getStatus() {
        return status;
    }
    
    public void setStatus(String status) {
        this.status = status;
    }
    
    public LocalDateTime getStartTime() {
        return startTime;
    }
    
    public void setStartTime(LocalDateTime startTime) {
        this.startTime = startTime;
    }
    
    public LocalDateTime getLastUpdateTime() {
        return lastUpdateTime;
    }
    
    public void setLastUpdateTime(LocalDateTime lastUpdateTime) {
        this.lastUpdateTime = lastUpdateTime;
    }
    
    public String getBucket() {
        return bucket;
    }
    
    public void setBucket(String bucket) {
        this.bucket = bucket;
    }
    
    public String getScope() {
        return scope;
    }
    
    public void setScope(String scope) {
        this.scope = scope;
    }
    
    public String getCollection() {
        return collection;
    }
    
    public void setCollection(String collection) {
        this.collection = collection;
    }
    
    public int getNetworkRetryCount() {
        return networkRetryCount;
    }
    
    public void setNetworkRetryCount(int networkRetryCount) {
        this.networkRetryCount = networkRetryCount;
    }
    
    public LocalDateTime getLastNetworkFailure() {
        return lastNetworkFailure;
    }
    
    public void setLastNetworkFailure(LocalDateTime lastNetworkFailure) {
        this.lastNetworkFailure = lastNetworkFailure;
    }
    
    @Override
    public String toString() {
        return String.format("MigrationCheckpoint{transferId='%s', table='%s', progress=%.2f%%, status='%s'}",
                transferId, tableName, getProgressPercentage(), status);
    }
}