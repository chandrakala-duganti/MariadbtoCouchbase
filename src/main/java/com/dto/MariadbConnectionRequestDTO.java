






package com.dto;

public class MariadbConnectionRequestDTO {
    private String host;
    private String port;
    private String username;
    private String password;
    private String database;
    
   
    private Boolean useSSL;
    private Boolean allowPublicKeyRetrieval;
    private String serverTimezone;
    private Integer connectTimeout;
    private Integer socketTimeout;
    private String characterEncoding;
    private Boolean autoReconnect;
    private String customParameters;
    
    
    private String[] tableTypes;
    
    
   
    public MariadbConnectionRequestDTO() {}
    
  
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    
    public String getPort() { return port; }
    public void setPort(String port) { this.port = port; }
    
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }
    
    public String getDatabase() { return database; }
    public void setDatabase(String database) { this.database = database; }
    
    public Boolean getUseSSL() { return useSSL; }
    public void setUseSSL(Boolean useSSL) { this.useSSL = useSSL; }
    
    public Boolean getAllowPublicKeyRetrieval() { return allowPublicKeyRetrieval; }
    public void setAllowPublicKeyRetrieval(Boolean allowPublicKeyRetrieval) { this.allowPublicKeyRetrieval = allowPublicKeyRetrieval; }
    
    public String getServerTimezone() { return serverTimezone; }
    public void setServerTimezone(String serverTimezone) { this.serverTimezone = serverTimezone; }
    
    public Integer getConnectTimeout() { return connectTimeout; }
    public void setConnectTimeout(Integer connectTimeout) { this.connectTimeout = connectTimeout; }
    
    public Integer getSocketTimeout() { return socketTimeout; }
    public void setSocketTimeout(Integer socketTimeout) { this.socketTimeout = socketTimeout; }
    
    public String getCharacterEncoding() { return characterEncoding; }
    public void setCharacterEncoding(String characterEncoding) { this.characterEncoding = characterEncoding; }
    
    public Boolean getAutoReconnect() { return autoReconnect; }
    public void setAutoReconnect(Boolean autoReconnect) { this.autoReconnect = autoReconnect; }
    
    public String getCustomParameters() { return customParameters; }
    public void setCustomParameters(String customParameters) { this.customParameters = customParameters; }
    
    public String[] getTableTypes() { 
        return tableTypes; 
    }
    
    public void setTableTypes(String[] tableTypes) { 
        this.tableTypes = tableTypes; 
    }
    
    
}

