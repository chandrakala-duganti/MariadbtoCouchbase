package com.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.sql.*;
import java.util.*;


public class DynamicIdFieldDetector {
    
    private static final Logger logger = LoggerFactory.getLogger(DynamicIdFieldDetector.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    
    
    private static final Map<String, String> idFieldCache = new HashMap<>();

   
    public static String determineIdField(Connection conn, String database, String tableName) {
        
        if (tableName == null || tableName.trim().isEmpty()) {
            logger.warn(" Table name is null/empty, using 'id'");
            return "id";
        }
        
        String cacheKey = database + "." + tableName;
        
       
        if (idFieldCache.containsKey(cacheKey)) {
            logger.debug(" Cache hit for {}: {}", cacheKey, idFieldCache.get(cacheKey));
            return idFieldCache.get(cacheKey);
        }
        
        String idField = null;
        
        try {
           
            idField = getPrimaryKeyFromTable(conn, database, tableName);
            if (idField != null) {
                logger.info(" PRIMARY KEY for {}: {}", tableName, idField);
                idFieldCache.put(cacheKey, idField);
                return idField;
            }
            
           
            idField = getFirstColumnFromTable(conn, database, tableName);
            if (idField != null) {
                logger.info(" FIRST COLUMN for {}: {}", tableName, idField);
                idFieldCache.put(cacheKey, idField);
                return idField;
            }
            
            
            idField = findIdLikeColumn(conn, database, tableName);
            if (idField != null) {
                logger.info(" ID-LIKE COLUMN for {}: {}", tableName, idField);
                idFieldCache.put(cacheKey, idField);
                return idField;
            }
            
            
            idField = guessIdFieldFromName(tableName);
            logger.warn(" GUESSED ID field for {}: {}", tableName, idField);
            
        } catch (Exception e) {
            logger.error(" Error detecting ID field for {}: {}", tableName, e.getMessage());
            idField = guessIdFieldFromName(tableName);
        }
        
        idFieldCache.put(cacheKey, idField);
        return idField;
    }

    private static String getPrimaryKeyFromTable(Connection conn, String database, String tableName) {
        String query = 
            "SELECT COLUMN_NAME " +
            "FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE " +
            "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? " +
            "AND CONSTRAINT_NAME = 'PRIMARY' " +
            "ORDER BY ORDINAL_POSITION LIMIT 1";
        
        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setString(1, database);
            stmt.setString(2, tableName);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("COLUMN_NAME");
                }
            }
        } catch (SQLException e) {
            logger.debug(" Table {} not found or no PRIMARY KEY", tableName);
        }
        
        return null;
    }

    private static String getFirstColumnFromTable(Connection conn, String database, String tableName) {
        String query = 
            "SELECT COLUMN_NAME " +
            "FROM INFORMATION_SCHEMA.COLUMNS " +
            "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? " +
            "ORDER BY ORDINAL_POSITION LIMIT 1";
        
        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setString(1, database);
            stmt.setString(2, tableName);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("COLUMN_NAME");
                }
            }
        } catch (SQLException e) {
            logger.debug(" Could not get first column for {}", tableName);
        }
        
        return null;
    }

    private static String findIdLikeColumn(Connection conn, String database, String tableName) {
        String query = 
            "SELECT COLUMN_NAME " +
            "FROM INFORMATION_SCHEMA.COLUMNS " +
            "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? " +
            "AND (COLUMN_NAME LIKE '%_id' " +
            "     OR COLUMN_NAME LIKE '%_number' " +
            "     OR COLUMN_NAME LIKE '%_code' " +
            "     OR COLUMN_NAME LIKE '%_key' " +
            "     OR COLUMN_NAME = 'id') " +
            "ORDER BY ORDINAL_POSITION LIMIT 1";
        
        try (PreparedStatement stmt = conn.prepareStatement(query)) {
            stmt.setString(1, database);
            stmt.setString(2, tableName);
            
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("COLUMN_NAME");
                }
            }
        } catch (SQLException e) {
            logger.debug(" Could not find ID-like column for {}", tableName);
        }
        
        return null;
    }

    private static String guessIdFieldFromName(String tableName) {
        String singular = tableName.replaceAll("s$", "");
        List<String> patterns = Arrays.asList(
            singular + "_id",
            singular + "_number",
            tableName + "_id",
            singular + "_code",
            "id"
        );
        return patterns.get(0);
    }

    public static String detectIdFieldFromJson(String jsonArrayStr) {
        if (jsonArrayStr == null || jsonArrayStr.trim().isEmpty() || 
            jsonArrayStr.equals("[]") || jsonArrayStr.equals("null")) {
            return "id";
        }
        
        try {
            JsonNode jsonNode = objectMapper.readTree(jsonArrayStr);
            
            if (!jsonNode.isArray() || jsonNode.size() == 0) {
                return "id";
            }
            
            JsonNode firstItem = jsonNode.get(0);
            if (!firstItem.isObject()) {
                return "id";
            }
            
            if (firstItem.has("id")) {
                return "id";
            }
            
            List<String> idPatterns = Arrays.asList("_id", "_number", "_code", "_key");
            Iterator<String> fieldNames = firstItem.fieldNames();
            List<String> allFields = new ArrayList<>();
            
            while (fieldNames.hasNext()) {
                String fieldName = fieldNames.next();
                allFields.add(fieldName);
                
                for (String pattern : idPatterns) {
                    if (fieldName.toLowerCase().endsWith(pattern)) {
                        logger.debug(" Detected ID field from JSON: {}", fieldName);
                        return fieldName;
                    }
                }
            }
            
            if (!allFields.isEmpty()) {
                return allFields.get(0);
            }
            
        } catch (Exception e) {
            logger.warn(" Error detecting ID from JSON: {}", e.getMessage());
        }
        
        return "id";
    }

    public static void clearCache() {
        idFieldCache.clear();
        logger.info(" ID field cache cleared");
    }
}
