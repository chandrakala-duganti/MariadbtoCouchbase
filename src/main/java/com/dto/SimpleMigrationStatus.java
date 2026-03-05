package com.dto;

import java.time.LocalDateTime;

public class SimpleMigrationStatus {
    private String jobId;
    private String status;
    private Long totalDocuments;
    private Long transferredDocuments;
    private Integer percentageComplete;
    private LocalDateTime lastUpdated;
    
    
    public SimpleMigrationStatus() {}
    
    
    public SimpleMigrationStatus(String jobId, String status, Long totalDocuments, 
                                Long transferredDocuments, Integer percentageComplete, 
                                LocalDateTime lastUpdated) {
        this.jobId = jobId;
        this.status = status;
        this.totalDocuments = totalDocuments;
        this.transferredDocuments = transferredDocuments;
        this.percentageComplete = percentageComplete;
        this.lastUpdated = lastUpdated;
    }
    
    
    public String getJobId() {
        return jobId;
    }
    
    public String getStatus() {
        return status;
    }
    
    public Long getTotalDocuments() {
        return totalDocuments;
    }
    
    public Long getTransferredDocuments() {
        return transferredDocuments;
    }
    
    public Integer getPercentageComplete() {
        return percentageComplete;
    }
    
    public LocalDateTime getLastUpdated() {
        return lastUpdated;
    }
    
   
    public void setJobId(String jobId) {
        this.jobId = jobId;
    }
    
    public void setStatus(String status) {
        this.status = status;
    }
    
    public void setTotalDocuments(Long totalDocuments) {
        this.totalDocuments = totalDocuments;
    }
    
    public void setTransferredDocuments(Long transferredDocuments) {
        this.transferredDocuments = transferredDocuments;
    }
    
    public void setPercentageComplete(Integer percentageComplete) {
        this.percentageComplete = percentageComplete;
    }
    
    public void setLastUpdated(LocalDateTime lastUpdated) {
        this.lastUpdated = lastUpdated;
    }
}