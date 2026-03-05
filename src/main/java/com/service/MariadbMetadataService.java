//
//package com.service;
//
//import com.dto.MariadbConnectionRequestDTO;
//import com.dto.MariadbConnectionResponseDTO;
//import org.springframework.stereotype.Service;
//import java.sql.*;
//import java.util.ArrayList;
//import java.util.HashMap;
//import java.util.List;
//import java.util.Map;
//
//@Service
//public class MariadbMetadataService {
//
//    public MariadbConnectionResponseDTO getMetadata(MariadbConnectionRequestDTO requestDTO) {
//        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
//        
//        try {
//            String url = buildDynamicUrl(requestDTO, null);
//            Connection connection = DriverManager.getConnection(url, requestDTO.getUsername(), requestDTO.getPassword());
//            
//            ResultSet databases = connection.getMetaData().getCatalogs();
//            
//            int totalDatabases = 0;
//            int totalTables = 0;
//            
//            while (databases.next()) {
//                String dbName = databases.getString("TABLE_CAT");
//                totalDatabases++;
//                
//                int tableCount = getTableCount(connection, dbName, requestDTO.getTableTypes());
//                totalTables += tableCount;
//            }
//            
//            databases.close();
//            connection.close();
//            
//            Map<String, Object> metadata = new HashMap<>();
//            metadata.put("totalDatabases", totalDatabases);
//            metadata.put("totalTables", totalTables);
//            
//            List<Map<String, Object>> responseData = new ArrayList<>();
//            responseData.add(metadata);
//            
//            response.setSuccess(true);
//            response.setMessage("Metadata fetched successfully");
//            response.setData(responseData);
//            
//        } catch (Exception e) {
//            response.setSuccess(false);
//            response.setMessage("Error fetching metadata: " + e.getMessage());
//        }
//        
//        return response;
//    }
//    
//    private int getTableCount(Connection connection, String database, String[] tableTypes) throws SQLException {
//        DatabaseMetaData metaData = connection.getMetaData();
//        
//        
//        String[] typesToUse = tableTypes;
//        if (typesToUse == null || typesToUse.length == 0) {
//           
//            typesToUse = new String[]{"TABLE"};
//        }
//        
//        ResultSet tables = metaData.getTables(database, null, "%", typesToUse);
//        
//        int count = 0;
//        while (tables.next()) {
//            count++;
//        }
//        tables.close();
//        return count;
//    }
//    
//    private String buildDynamicUrl(MariadbConnectionRequestDTO request, String database) {
//        StringBuilder url = new StringBuilder();
//        
//      
//        url.append("jdbc:mysql://")
//           .append(request.getHost()).append(":")
//           .append(request.getPort());
//        
//        if (database != null && !database.trim().isEmpty()) {
//            url.append("/").append(database);
//        }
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
//        if (!parameters.isEmpty()) {
//            url.append("?");
//            url.append(String.join("&", parameters));
//        }
//        
//        return url.toString();
//    }
//}









package com.service;

import com.dto.MariadbConnectionRequestDTO;
import com.dto.MariadbConnectionResponseDTO;
import org.springframework.stereotype.Service;
import java.sql.*;
import java.util.*;

@Service
public class MariadbMetadataService {

    // Register MariaDB Driver
    static {
        try {
            Class.forName("org.mariadb.jdbc.Driver");
            System.out.println("✅ MariaDB JDBC Driver Registered Successfully");
        } catch (ClassNotFoundException e) {
            System.err.println("❌ MariaDB JDBC Driver not found!");
            // Don't throw exception in static block to allow Spring to start
        }
    }

    /**
     * Get total count of databases and tables only
     * Returns only {totalDatabases, totalTables} without detailed metadata
     */
    public MariadbConnectionResponseDTO getMetadata(MariadbConnectionRequestDTO requestDTO) {
        System.out.println("📥 === STARTING METADATA COUNT FETCH ===");
        
        MariadbConnectionResponseDTO response = new MariadbConnectionResponseDTO();
        response.setSuccess(false);
        response.setMessage("Processing request...");
        
        Connection connection = null;
        
        try {
            // Validate required fields
            if (requestDTO == null) {
                throw new IllegalArgumentException("Request cannot be null");
            }
            
            String host = requestDTO.getHost();
            String port = requestDTO.getPort();
            String username = requestDTO.getUsername();
            
            if (host == null || host.trim().isEmpty()) {
                throw new IllegalArgumentException("Host is required");
            }
            if (port == null || port.trim().isEmpty()) {
                throw new IllegalArgumentException("Port is required");
            }
            if (username == null || username.trim().isEmpty()) {
                throw new IllegalArgumentException("Username is required");
            }
            
            // Log request (mask password)
            System.out.println("📋 Request Details:");
            System.out.println("  Host: " + host);
            System.out.println("  Port: " + port);
            System.out.println("  Username: " + username);
            System.out.println("  Password: " + (requestDTO.getPassword() != null ? "[PROVIDED]" : "[NOT PROVIDED]"));
            
            // Build connection URL
            String url = buildConnectionUrl(requestDTO);
            System.out.println("🔗 Connecting to: " + url);
            
            // Establish connection
            String password = requestDTO.getPassword() != null ? requestDTO.getPassword() : "";
            connection = DriverManager.getConnection(url, username, password);
            
            System.out.println("✅ Connected successfully!");
            
            // Get server metadata
            DatabaseMetaData metaData = connection.getMetaData();
            
            // Count databases
            System.out.println("📊 Counting databases...");
            int totalDatabases = 0;
            int totalTables = 0;
            
            try (ResultSet databases = metaData.getCatalogs()) {
                while (databases.next()) {
                    String dbName = databases.getString("TABLE_CAT");
                    if (dbName != null && !dbName.trim().isEmpty()) {
                        totalDatabases++;
                        
                        // Count tables for this database
                        int tableCount = countTablesForDatabase(metaData, dbName);
                        totalTables += tableCount;
                        
                        System.out.println("  Found database: " + dbName + " (Tables: " + tableCount + ")");
                    }
                }
            }
            
            System.out.println("📈 COUNT SUMMARY:");
            System.out.println("  Total Databases: " + totalDatabases);
            System.out.println("  Total Tables: " + totalTables);
            
            // Prepare response data - ONLY totals
            Map<String, Object> resultData = new HashMap<>();
            resultData.put("totalDatabases", totalDatabases);
            resultData.put("totalTables", totalTables);
            
            // Optional: Add server info if needed
            resultData.put("serverVersion", metaData.getDatabaseProductVersion());
            resultData.put("serverName", metaData.getDatabaseProductName());
            
            // Create response list
            List<Map<String, Object>> dataList = new ArrayList<>();
            dataList.add(resultData);
            
            // Set response
            response.setSuccess(true);
            response.setMessage("Successfully retrieved database and table counts");
            response.setData(dataList);
            
            System.out.println("✅ === METADATA COUNT FETCH COMPLETED ===");
            
        } catch (SQLException e) {
            handleDatabaseError(e, response);
            
        } catch (IllegalArgumentException e) {
            System.err.println("❌ VALIDATION ERROR: " + e.getMessage());
            response.setSuccess(false);
            response.setMessage("Validation Error: " + e.getMessage());
            response.setData(null);
            
        } catch (Exception e) {
            System.err.println("❌ UNEXPECTED ERROR: " + e.getMessage());
            e.printStackTrace();
            
            response.setSuccess(false);
            response.setMessage("Unexpected Error: " + e.getClass().getSimpleName() + " - " + e.getMessage());
            response.setData(null);
            
        } finally {
            // Close connection
            if (connection != null) {
                try {
                    connection.close();
                    System.out.println("🔌 Connection closed");
                } catch (SQLException e) {
                    System.err.println("⚠️ Warning: Error closing connection: " + e.getMessage());
                }
            }
            System.out.println("====================================\n");
        }
        
        return response;
    }
    
    /**
     * Count tables for a specific database
     */
    private int countTablesForDatabase(DatabaseMetaData metaData, String databaseName) throws SQLException {
        int count = 0;
        
        // Only count regular tables (not views, system tables, etc.)
        String[] tableTypes = {"TABLE"};
        
        try (ResultSet tables = metaData.getTables(databaseName, null, "%", tableTypes)) {
            while (tables.next()) {
                count++;
            }
        }
        
        return count;
    }
    
    /**
     * Build connection URL with parameters
     */
    private String buildConnectionUrl(MariadbConnectionRequestDTO request) {
        StringBuilder url = new StringBuilder();
        
        // Base URL
        url.append("jdbc:mariadb://")
           .append(request.getHost())
           .append(":")
           .append(request.getPort());
        
        // Add database if specified
        if (request.getDatabase() != null && !request.getDatabase().trim().isEmpty()) {
            url.append("/").append(request.getDatabase());
        }
        
        // Add parameters
        List<String> params = new ArrayList<>();
        
        // SSL settings
        params.add("useSSL=" + (request.getUseSSL() != null ? request.getUseSSL() : false));
        params.add("allowPublicKeyRetrieval=" + (request.getAllowPublicKeyRetrieval() != null ? request.getAllowPublicKeyRetrieval() : true));
        
        // Timezone
        params.add("serverTimezone=" + (request.getServerTimezone() != null && !request.getServerTimezone().isEmpty() 
            ? request.getServerTimezone() : "UTC"));
        
        // Character encoding
        params.add("characterEncoding=" + (request.getCharacterEncoding() != null && !request.getCharacterEncoding().isEmpty()
            ? request.getCharacterEncoding() : "UTF-8"));
        
        // Timeouts
        params.add("connectTimeout=" + (request.getConnectTimeout() != null ? request.getConnectTimeout() : 10000));
        params.add("socketTimeout=" + (request.getSocketTimeout() != null ? request.getSocketTimeout() : 30000));
        
        // Add all parameters to URL
        if (!params.isEmpty()) {
            url.append("?").append(String.join("&", params));
        }
        
        return url.toString();
    }
    
    /**
     * Handle database errors
     */
    private void handleDatabaseError(SQLException e, MariadbConnectionResponseDTO response) {
        System.err.println("❌ DATABASE ERROR:");
        System.err.println("  Message: " + e.getMessage());
        System.err.println("  SQL State: " + e.getSQLState());
        System.err.println("  Error Code: " + e.getErrorCode());
        
        String userMessage;
        
        // Provide user-friendly messages for common errors
        if (e.getMessage().contains("Access denied")) {
            userMessage = "Access denied - Invalid username or password";
        } else if (e.getMessage().contains("Communications link failure")) {
            userMessage = "Cannot connect to database server. Check host, port, and network connectivity";
        } else if (e.getMessage().contains("Unknown database")) {
            userMessage = "Database not found";
        } else if (e.getErrorCode() == 0 && e.getMessage().contains("not found")) {
            userMessage = "Database driver not found. Check MariaDB dependency";
        } else {
            userMessage = "Database error: " + e.getMessage();
        }
        
        response.setSuccess(false);
        response.setMessage(userMessage);
        response.setData(null);
    }
}