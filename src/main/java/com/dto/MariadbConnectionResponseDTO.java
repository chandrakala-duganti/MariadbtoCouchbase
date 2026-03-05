









package com.dto;

import java.util.List;
import java.util.Map;

public class 	MariadbConnectionResponseDTO {
    private boolean success;
    private String message;
    private String serverVersion;
    private List<Map<String, Object>> data;
    
   
    public MariadbConnectionResponseDTO() {}
    
    public MariadbConnectionResponseDTO(boolean success, String message) {
        this.success = success;
        this.message = message;
    }
    
   
    public boolean isSuccess() { return success; }
    public void setSuccess(boolean success) { this.success = success; }
    
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }
    
    public String getServerVersion() { return serverVersion; }
    public void setServerVersion(String serverVersion) { this.serverVersion = serverVersion; }
    
    public List<Map<String, Object>> getData() { return data; }
    public void setData(List<Map<String, Object>> data) { this.data = data; }
}