
package com.dto;

import java.time.LocalDateTime;

public class MigrationRequestDTO {
    private String jobId;
    private String status;
    private Long totalDocuments;
    private Long transferredDocuments;
    private Long failedDocuments;
    private Double documentsPerSecond;
    private Integer percentageComplete;
    private String currentTable;
    private String currentOperation;
    private LocalDateTime startTime;
    private LocalDateTime estimatedCompletionTime;
    private String errorMessage;
    
   
    public MigrationRequestDTO() {}
    
    public MigrationRequestDTO(String jobId, String status) {
        this.jobId = jobId;
        this.status = status;
    }
    
   
    public String getJobId() {
        return jobId;
    }
    
    public void setJobId(String jobId) {
        this.jobId = jobId;
    }
    
    public String getStatus() {
        return status;
    }
    
    public void setStatus(String status) {
        this.status = status;
    }
    
    public Long getTotalDocuments() {
        return totalDocuments;
    }
    
    public void setTotalDocuments(Long totalDocuments) {
        this.totalDocuments = totalDocuments;
    }
    
    public Long getTransferredDocuments() {
        return transferredDocuments;
    }
    
    public void setTransferredDocuments(Long transferredDocuments) {
        this.transferredDocuments = transferredDocuments;
    }
    
    public Long getFailedDocuments() {
        return failedDocuments;
    }
    
    public void setFailedDocuments(Long failedDocuments) {
        this.failedDocuments = failedDocuments;
    }
    
    public Double getDocumentsPerSecond() {
        return documentsPerSecond;
    }
    
    public void setDocumentsPerSecond(Double documentsPerSecond) {
        this.documentsPerSecond = documentsPerSecond;
    }
    
    public Integer getPercentageComplete() {
        return percentageComplete;
    }
    
    public void setPercentageComplete(Integer percentageComplete) {
        this.percentageComplete = percentageComplete;
    }
    
    public String getCurrentTable() {
        return currentTable;
    }
    
    public void setCurrentTable(String currentTable) {
        this.currentTable = currentTable;
    }
    
    public String getCurrentOperation() {
        return currentOperation;
    }
    
    public void setCurrentOperation(String currentOperation) {
        this.currentOperation = currentOperation;
    }
    
    public LocalDateTime getStartTime() {
        return startTime;
    }
    
    public void setStartTime(LocalDateTime startTime) {
        this.startTime = startTime;
    }
    
    public LocalDateTime getEstimatedCompletionTime() {
        return estimatedCompletionTime;
    }
    
    public void setEstimatedCompletionTime(LocalDateTime estimatedCompletionTime) {
        this.estimatedCompletionTime = estimatedCompletionTime;
    }
    
    public String getErrorMessage() {
        return errorMessage;
    }
    
    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }
    
    
    public String getEstimatedTimeRemaining() {
        if (documentsPerSecond == null || documentsPerSecond <= 0 || 
            totalDocuments == null || transferredDocuments == null) {
            return "Calculating...";
        }
        
        long remaining = totalDocuments - transferredDocuments;
        long secondsRemaining = (long) (remaining / documentsPerSecond);
        
        if (secondsRemaining < 60) {
            return secondsRemaining + " seconds";
        } else if (secondsRemaining < 3600) {
            return (secondsRemaining / 60) + " minutes";
        } else {
            return (secondsRemaining / 3600) + " hours " + ((secondsRemaining % 3600) / 60) + " minutes";
        }
    }
}
