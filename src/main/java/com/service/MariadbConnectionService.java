//
//
//
//
//
//
//
//
//package com.service;
//
//import com.dto.MariadbConnectionRequestDTO;
//import com.dto.MariadbConnectionResponseDTO;
//import org.springframework.stereotype.Service;
//import java.sql.*;
//import java.util.*;
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//
//@Service
//public class MariadbConnectionService {
//    private static final Logger logger = LoggerFactory.getLogger(MariadbConnectionService.class);
//    private MariadbConnectionRequestDTO currentConnection;
//
//    
//    public void storeConnectionConfig(MariadbConnectionRequestDTO requestDTO) {
//        this.currentConnection = requestDTO;
//        logger.info("Stored MySQL connection config for host: {}", requestDTO.getHost());
//    }
//
//   
//    public MariadbConnectionRequestDTO getStoredConnectionConfig() {
//        return this.currentConnection;
//    }
//
//    public MariadbConnectionResponseDTO testConnection(MariadbConnectionRequestDTO requestDTO) {
//        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
//        
//        try {
//           
//            String url = buildCompletelyDynamicUrl(requestDTO, null);
//            Connection connection = DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
//            
//            boolean isValid = connection.isValid(2);
//            String serverVersion = connection.getMetaData().getDatabaseProductVersion();
//            String serverName = connection.getMetaData().getDatabaseProductName();
//            
//            connection.close();
//            
//           
//            if (isValid) {
//                storeConnectionConfig(requestDTO);
//            }
//            
//            response.setSuccess(isValid);
//            response.setServerVersion(serverVersion);
//            response.setMessage(isValid ? 
//                "MySQL connection successful! Server: " + serverName : 
//                "MySQL connection failed!");
//            
//        } catch (SQLException e) {
//            response.setSuccess(false);
//            response.setMessage("Database connection failed: " + e.getMessage());
//        }
//        
//        return response;
//    }
//    
//    public MariadbConnectionResponseDTO getDatabases(MariadbConnectionRequestDTO requestDTO) {
//       
//        storeConnectionConfig(requestDTO);
//        
//        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
//        
//        try {
//            String url = buildCompletelyDynamicUrl(requestDTO, null);
//            Connection connection = DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
//            
//            ResultSet resultSet = connection.getMetaData().getCatalogs();
//            
//            List<Map<String, Object>> databases = new ArrayList<>();
//            while (resultSet.next()) {
//                Map<String, Object> dbInfo = new HashMap<>();
//                dbInfo.put("databaseName", resultSet.getString("TABLE_CAT"));
//                databases.add(dbInfo);
//            }
//            
//            resultSet.close();
//            connection.close();
//            
//            response.setSuccess(true);
//            response.setMessage("Found " + databases.size() + " databases");
//            response.setData(databases);
//            
//        } catch (SQLException e) {
//            response.setSuccess(false);
//            response.setMessage("Failed to get databases: " + e.getMessage());
//        }
//        
//        return response;
//    }
//    
//    public MariadbConnectionResponseDTO getTables(MariadbConnectionRequestDTO requestDTO) {
//        
//        storeConnectionConfig(requestDTO);
//        
//        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
//        
//        try {
//            String url = buildCompletelyDynamicUrl(requestDTO, requestDTO.getDatabase());
//            Connection connection = DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
//            
//            DatabaseMetaData metaData = connection.getMetaData();
//            ResultSet resultSet = metaData.getTables(requestDTO.getDatabase(), null, "%", new String[]{"TABLE"});
//            
//            List<Map<String, Object>> tables = new ArrayList<>();
//            while (resultSet.next()) {
//                Map<String, Object> tableInfo = new HashMap<>();
//                tableInfo.put("tableName", resultSet.getString("TABLE_NAME"));
//                tableInfo.put("tableType", resultSet.getString("TABLE_TYPE"));
//                tables.add(tableInfo);
//            }
//            
//            resultSet.close();
//            connection.close();
//            
//            response.setSuccess(true);
//            response.setMessage("Found " + tables.size() + " tables in database: " + requestDTO.getDatabase());
//            response.setData(tables);
//            
//        } catch (SQLException e) {
//            response.setSuccess(false);
//            response.setMessage("Failed to get tables: " + e.getMessage());
//        }
//        
//        return response;
//    }
//    
//    
//    public Connection getConnectionForDatabase(MariadbConnectionRequestDTO requestDTO, String database) throws SQLException {
//        String url = buildCompletelyDynamicUrl(requestDTO, database);
//        logger.info("Creating MySQL connection for database: {}", database);
//        return DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
//    }
//    
//   
//    private String buildCompletelyDynamicUrl(MariadbConnectionRequestDTO request, String database) {
//        StringBuilder url = new StringBuilder();
//        
//        
//        url.append("jdbc:mysql://")
//           .append(request.getHost()).append(":")
//           .append(request.getPort());
//        
//        
//        if (database != null && !database.trim().isEmpty()) {
//            url.append("/").append(database);
//        }
//        
//       
//        List<String> parameters = new ArrayList<>();
//        
//        if (request.getUseSSL() != null) {
//            parameters.add("useSSL=" + request.getUseSSL());
//        }
//        
//        if (request.getAllowPublicKeyRetrieval() != null) {
//            parameters.add("allowPublicKeyRetrieval=" + request.getAllowPublicKeyRetrieval());
//        }
//        
//        if (request.getServerTimezone() != null && !request.getServerTimezone().trim().isEmpty()) {
//            parameters.add("serverTimezone=" + request.getServerTimezone());
//        }
//        
//        if (request.getConnectTimeout() != null) {
//            parameters.add("connectTimeout=" + request.getConnectTimeout());
//        }
//        
//        if (request.getSocketTimeout() != null) {
//            parameters.add("socketTimeout=" + request.getSocketTimeout());
//        }
//        
//        if (request.getCharacterEncoding() != null && !request.getCharacterEncoding().trim().isEmpty()) {
//            parameters.add("characterEncoding=" + request.getCharacterEncoding());
//        }
//        
//        if (request.getAutoReconnect() != null) {
//            parameters.add("autoReconnect=" + request.getAutoReconnect());
//        }
//        
//        if (request.getCustomParameters() != null && !request.getCustomParameters().trim().isEmpty()) {
//            parameters.add(request.getCustomParameters());
//        }
//        
//       
//        if (!parameters.isEmpty()) {
//            url.append("?");
//            url.append(String.join("&", parameters));
//        }
//        
//        return url.toString();
//    }
//
//	public Connection getConnection() {
//		
//		return null;
//	}
//}






package com.service;

import com.dto.MariadbConnectionRequestDTO;
import com.dto.MariadbConnectionResponseDTO;
import org.springframework.stereotype.Service;
import java.sql.*;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class MariadbConnectionService {
    private static final Logger logger = LoggerFactory.getLogger(MariadbConnectionService.class);
    private MariadbConnectionRequestDTO currentConnection;

    
    public void storeConnectionConfig(MariadbConnectionRequestDTO requestDTO) {
        this.currentConnection = requestDTO;
        logger.info("Stored MariaDB connection config for host: {}", requestDTO.getHost());
    }

   
    public MariadbConnectionRequestDTO getStoredConnectionConfig() {
        return this.currentConnection;
    }

    public MariadbConnectionResponseDTO testConnection(MariadbConnectionRequestDTO requestDTO) {
        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
        
        try {
           
            String url = buildCompletelyDynamicUrl(requestDTO, null);
            logger.info("Attempting MariaDB connection with URL: {}", url);
            
            Connection connection = DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
            
            boolean isValid = connection.isValid(2);
            String serverVersion = connection.getMetaData().getDatabaseProductVersion();
            String serverName = connection.getMetaData().getDatabaseProductName();
            
            connection.close();
            
           
            if (isValid) {
                storeConnectionConfig(requestDTO);
            }
            
            response.setSuccess(isValid);
            response.setServerVersion(serverVersion);
            response.setMessage(isValid ? 
                "MariaDB connection successful! Server: " + serverName : 
                "MariaDB connection failed!");
            
        } catch (SQLException e) {
            response.setSuccess(false);
            response.setMessage("MariaDB connection failed: " + e.getMessage());
            logger.error("MariaDB connection error: {}", e.getMessage());
        }
        
        return response;
    }
    
    public MariadbConnectionResponseDTO getDatabases(MariadbConnectionRequestDTO requestDTO) {
       
        storeConnectionConfig(requestDTO);
        
        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
        
        try {
            String url = buildCompletelyDynamicUrl(requestDTO, null);
            logger.info("Getting databases with URL: {}", url);
            
            Connection connection = DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
            
            ResultSet resultSet = connection.getMetaData().getCatalogs();
            
            List<Map<String, Object>> databases = new ArrayList<>();
            while (resultSet.next()) {
                Map<String, Object> dbInfo = new HashMap<>();
                dbInfo.put("databaseName", resultSet.getString("TABLE_CAT"));
                databases.add(dbInfo);
            }
            
            resultSet.close();
            connection.close();
            
            response.setSuccess(true);
            response.setMessage("Found " + databases.size() + " MariaDB databases");
            response.setData(databases);
            
        } catch (SQLException e) {
            response.setSuccess(false);
            response.setMessage("Failed to get MariaDB databases: " + e.getMessage());
            logger.error("Error getting databases: {}", e.getMessage());
        }
        
        return response;
    }
    
    public MariadbConnectionResponseDTO getTables(MariadbConnectionRequestDTO requestDTO) {
        
        storeConnectionConfig(requestDTO);
        
        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
        
        try {
            String url = buildCompletelyDynamicUrl(requestDTO, requestDTO.getDatabase());
            logger.info("Getting tables with URL: {}", url);
            
            Connection connection = DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
            
            DatabaseMetaData metaData = connection.getMetaData();
            ResultSet resultSet = metaData.getTables(requestDTO.getDatabase(), null, "%", new String[]{"TABLE"});
            
            List<Map<String, Object>> tables = new ArrayList<>();
            while (resultSet.next()) {
                Map<String, Object> tableInfo = new HashMap<>();
                tableInfo.put("tableName", resultSet.getString("TABLE_NAME"));
                tableInfo.put("tableType", resultSet.getString("TABLE_TYPE"));
                tables.add(tableInfo);
            }
            
            resultSet.close();
            connection.close();
            
            response.setSuccess(true);
            response.setMessage("Found " + tables.size() + " tables in MariaDB database: " + requestDTO.getDatabase());
            response.setData(tables);
            
        } catch (SQLException e) {
            response.setSuccess(false);
            response.setMessage("Failed to get tables from MariaDB: " + e.getMessage());
            logger.error("Error getting tables: {}", e.getMessage());
        }
        
        return response;
    }
    
    
    public Connection getConnectionForDatabase(MariadbConnectionRequestDTO requestDTO, String database) throws SQLException {
        String url = buildCompletelyDynamicUrl(requestDTO, database);
        logger.info("Creating MariaDB connection for database: {}", database);
        return DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
    }
    
   
    private String buildCompletelyDynamicUrl(MariadbConnectionRequestDTO request, String database) {
        StringBuilder url = new StringBuilder();
        
        // ✅ CHANGED TO MariaDB URL format
        url.append("jdbc:mariadb://")
           .append(request.getHost()).append(":")
           .append(request.getPort());
        
        
        if (database != null && !database.trim().isEmpty()) {
            url.append("/").append(database);
        }
        
       
        List<String> parameters = new ArrayList<>();
        
        // Add default parameters for MariaDB
        parameters.add("useSSL=false");
        parameters.add("allowPublicKeyRetrieval=true");
        parameters.add("serverTimezone=UTC");
        
        if (request.getUseSSL() != null) {
            parameters.removeIf(p -> p.startsWith("useSSL="));
            parameters.add("useSSL=" + request.getUseSSL());
        }
        
        if (request.getAllowPublicKeyRetrieval() != null) {
            parameters.removeIf(p -> p.startsWith("allowPublicKeyRetrieval="));
            parameters.add("allowPublicKeyRetrieval=" + request.getAllowPublicKeyRetrieval());
        }
        
        if (request.getServerTimezone() != null && !request.getServerTimezone().trim().isEmpty()) {
            parameters.removeIf(p -> p.startsWith("serverTimezone="));
            parameters.add("serverTimezone=" + request.getServerTimezone());
        }
        
        if (request.getConnectTimeout() != null) {
            parameters.add("connectTimeout=" + request.getConnectTimeout());
        }
        
        if (request.getSocketTimeout() != null) {
            parameters.add("socketTimeout=" + request.getSocketTimeout());
        }
        
        if (request.getCharacterEncoding() != null && !request.getCharacterEncoding().trim().isEmpty()) {
            parameters.add("characterEncoding=" + request.getCharacterEncoding());
        }
        
        if (request.getAutoReconnect() != null) {
            parameters.add("autoReconnect=" + request.getAutoReconnect());
        }
        
        if (request.getCustomParameters() != null && !request.getCustomParameters().trim().isEmpty()) {
            parameters.add(request.getCustomParameters());
        }
        
       
        if (!parameters.isEmpty()) {
            url.append("?");
            url.append(String.join("&", parameters));
        }
        
        logger.debug("Built MariaDB URL: {}", url.toString());
        return url.toString();
    }

    public Connection getConnection() throws SQLException {
        if (currentConnection == null) {
            throw new SQLException("No MariaDB connection configured");
        }
        
        String url = buildCompletelyDynamicUrl(currentConnection, currentConnection.getDatabase());
        return DriverManager.getConnection(url, currentConnection.getUsername(), currentConnection.getPassword());
    }
    
    // Helper method to test driver loading
    public String checkDriver() {
        StringBuilder result = new StringBuilder();
        
        try {
            Class.forName("org.mariadb.jdbc.Driver");
            result.append("✅ MariaDB Driver loaded successfully!\n");
        } catch (ClassNotFoundException e) {
            result.append("❌ MariaDB Driver NOT found!\n");
        }
        
       
        
        return result.toString();
    }
}
