




package com.service;

import com.couchbase.client.java.Collection;
import com.couchbase.client.java.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.sql.*;
import java.util.*;
import java.util.Date;

@Service
public class Compositeprimary {
    private static final Logger logger = LoggerFactory.getLogger(Compositeprimary.class);

   
    public boolean shouldUseGroupedStructure(List<String> primaryKeyColumns) {
        return primaryKeyColumns != null && primaryKeyColumns.size() > 1;
    }

   
    public Map<String, Object> migrateCompositeKeyAsGrouped(Connection mysqlConnection, 
                                                           Collection couchbaseCollection, 
                                                           String tableName,
                                                           List<String> primaryKeyColumns,
                                                           String groupingColumn,
                                                           String itemsFieldName,
                                                           String documentIdSeparator,
                                                           Integer progressUpdateInterval,
                                                           Integer maxErrorThreshold,
                                                           Integer sampleSize,
                                                           Integer connectionTimeout,
                                                           Boolean includeKeyMetadata) throws SQLException {
        
        Map<String, Object> tableResult = new HashMap<>();
        tableResult.put("tableName", tableName);
        
       
        if (primaryKeyColumns == null || primaryKeyColumns.size() < 2) {
            tableResult.put("success", false);
            tableResult.put("error", "Composite primary key requires at least 2 columns");
            return tableResult;
        }

       
        String actualGroupingColumn;
        if (groupingColumn != null) {
            if (!primaryKeyColumns.contains(groupingColumn)) {
                tableResult.put("success", false);
                tableResult.put("error", "Provided grouping column is not part of primary key");
                return tableResult;
            }
            actualGroupingColumn = groupingColumn;
        } else {
            actualGroupingColumn = primaryKeyColumns.get(0);
        }

       
        String actualItemsFieldName = itemsFieldName != null ? itemsFieldName : tableName;
        String actualDocumentIdSeparator = documentIdSeparator != null ? documentIdSeparator : "::";
        int actualProgressInterval = progressUpdateInterval != null ? progressUpdateInterval : 100;
        int actualMaxErrors = maxErrorThreshold != null ? maxErrorThreshold : 10;
        int actualSampleSize = sampleSize != null ? sampleSize : 5;
        int actualConnectionTimeout = connectionTimeout != null ? connectionTimeout : 2;
        boolean actualIncludeMetadata = includeKeyMetadata != null ? includeKeyMetadata : false;

        logger.info("Starting composite migration for table: {} with grouping column: {}", 
                   tableName, actualGroupingColumn);

        long totalRows = getTableRowCount(mysqlConnection, tableName);
        tableResult.put("totalRowsInTable", totalRows);
        
        if (totalRows == 0) {
            logger.warn("Table is empty: {}", tableName);
            tableResult.put("success", false);
            tableResult.put("recordsMigrated", 0);
            tableResult.put("itemsGrouped", 0);
            tableResult.put("error", "Table is empty");
            return tableResult;
        }

        Set<Object> groupingValues = getDistinctGroupingValues(mysqlConnection, tableName, actualGroupingColumn);
        logger.info("Found {} distinct grouping values for table: {}", groupingValues.size(), tableName);
        
        if (groupingValues.isEmpty()) {
            logger.error("No distinct grouping values found for column: {}", actualGroupingColumn);
            tableResult.put("success", false);
            tableResult.put("recordsMigrated", 0);
            tableResult.put("itemsGrouped", 0);
            tableResult.put("error", "No distinct grouping values found");
            return tableResult;
        }

        int totalDocumentsCreated = 0;
        int totalItemsGrouped = 0;
        List<String> generatedDocumentIds = new ArrayList<>();
        List<String> migrationErrors = new ArrayList<>();

        int processedCount = 0;
        for (Object groupingValue : groupingValues) {
            if (groupingValue == null) {
                continue;
            }
            
            processedCount++;
            if (processedCount % actualProgressInterval == 0) {
                logger.info("Migration progress: {}/{} grouping values processed", 
                           processedCount, groupingValues.size());
            }

            try {
                String documentId = generateDocumentId(tableName, groupingValue, actualDocumentIdSeparator);
                
                List<JsonObject> childRecords = getRecordsForGroupingValue(mysqlConnection, tableName, 
                                                                         actualGroupingColumn, groupingValue, 
                                                                         primaryKeyColumns);
                
                if (!childRecords.isEmpty()) {
                    JsonObject groupedDocument = createGroupedDocument(actualGroupingColumn, groupingValue, 
                                                                     childRecords, actualItemsFieldName, 
                                                                     primaryKeyColumns, actualIncludeMetadata);
                    
                    try {
                        couchbaseCollection.upsert(documentId, groupedDocument);
                        
                        generatedDocumentIds.add(documentId);
                        totalDocumentsCreated++;
                        totalItemsGrouped += childRecords.size();
                        
                    } catch (Exception e) {
                        String errorMsg = String.format("Couchbase insert failed for document %s: %s", 
                                                      documentId, e.getMessage());
                        logger.error("Couchbase insertion error: {}", errorMsg);
                        migrationErrors.add(errorMsg);
                    }
                }
                
            } catch (Exception e) {
                String errorMsg = String.format("Failed to process grouping value %s: %s", 
                                              groupingValue, e.getMessage());
                logger.error("Processing error: {}", errorMsg);
                migrationErrors.add(errorMsg);
                
                if (migrationErrors.size() >= actualMaxErrors) {
                    logger.warn("Too many errors for table {}, stopping migration", tableName);
                    break;
                }
            }
        }
        
        tableResult.put("success", migrationErrors.isEmpty());
        tableResult.put("recordsMigrated", totalDocumentsCreated);
        tableResult.put("itemsGrouped", totalItemsGrouped);
        tableResult.put("primaryKeyColumns", primaryKeyColumns);
        tableResult.put("groupingColumn", actualGroupingColumn);
        tableResult.put("distinctGroupingValues", groupingValues.size());
        tableResult.put("migrationErrors", migrationErrors);
        tableResult.put("errorCount", migrationErrors.size());
        
        if (!generatedDocumentIds.isEmpty()) {
            int finalSampleSize = Math.min(generatedDocumentIds.size(), actualSampleSize);
            tableResult.put("sampleDocumentIds", generatedDocumentIds.subList(0, finalSampleSize));
        }
        
        tableResult.put("configurationUsed", Map.of(
            "itemsFieldName", actualItemsFieldName,
            "documentIdSeparator", actualDocumentIdSeparator,
            "progressUpdateInterval", actualProgressInterval,
            "maxErrorThreshold", actualMaxErrors,
            "sampleSize", actualSampleSize,
            "includeKeyMetadata", actualIncludeMetadata
        ));
        
        if (totalDocumentsCreated == 0) {
            logger.error("No documents created for table: {}", tableName);
        } else {
            logger.info("Composite migration completed: Table {} - {} documents from {} records", 
                       tableName, totalDocumentsCreated, totalItemsGrouped);
        }
        
        if (!migrationErrors.isEmpty()) {
            logger.warn("Migration completed with {} errors for table: {}", 
                       migrationErrors.size(), tableName);
        }
        
        return tableResult;
    }

    
    public Map<String, Object> migrateCompositeKeyAsGrouped(Connection mysqlConnection, 
                                                           Collection couchbaseCollection, 
                                                           String tableName,
                                                           List<String> primaryKeyColumns) throws SQLException {
        return migrateCompositeKeyAsGrouped(mysqlConnection, couchbaseCollection, tableName, 
                                          primaryKeyColumns, null, null, null, null, null, null, null, null);
    }

   
    private long getTableRowCount(Connection connection, String tableName) throws SQLException {
        String query = "SELECT COUNT(*) as row_count FROM `" + tableName + "`";
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {
            if (rs.next()) {
                return rs.getLong("row_count");
            }
        }
        return 0;
    }

    
    private String generateDocumentId(String tableName, Object groupingValue, String separator) {
    	return groupingValue.toString();
    }

   
    private Set<Object> getDistinctGroupingValues(Connection connection, String tableName, 
                                                 String groupingColumn) throws SQLException {
        Set<Object> groupingValues = new LinkedHashSet<>();
        String query = "SELECT DISTINCT `" + groupingColumn + "` FROM `" + tableName + "`";
        
        try (PreparedStatement stmt = connection.prepareStatement(query);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                Object value = rs.getObject(1);
                if (!rs.wasNull()) {
                    groupingValues.add(value);
                }
            }
        }
        return groupingValues;
    }

    private List<JsonObject> getRecordsForGroupingValue(Connection connection, String tableName, 
                                                       String groupingColumn, Object groupingValue,
                                                       List<String> primaryKeyColumns) throws SQLException {
        List<JsonObject> records = new ArrayList<>();
        
        String query = buildGroupingQuery(tableName, groupingColumn, primaryKeyColumns);
        
        try (PreparedStatement stmt = connection.prepareStatement(query)) {
            stmt.setObject(1, groupingValue);
            
            try (ResultSet rs = stmt.executeQuery()) {
                ResultSetMetaData metaData = rs.getMetaData();
                int columnCount = metaData.getColumnCount();
                
                while (rs.next()) {
                    JsonObject record = convertResultSetToJsonObject(rs, metaData, columnCount, groupingColumn);
                    records.add(record);
                }
            }
        }
        return records;
    }

    
    private String buildGroupingQuery(String tableName, String groupingColumn, 
                                    List<String> primaryKeyColumns) {
        StringBuilder query = new StringBuilder("SELECT * FROM `");
        query.append(tableName);
        query.append("` WHERE `");
        query.append(groupingColumn);
        query.append("` = ?");
        
        
        if (!primaryKeyColumns.isEmpty()) {
            query.append(" ORDER BY ");
            for (int i = 0; i < primaryKeyColumns.size(); i++) {
                if (i > 0) query.append(", ");
                query.append("`");
                query.append(primaryKeyColumns.get(i));
                query.append("`");
            }
        }
        
        return query.toString();
    }

    
    private JsonObject convertResultSetToJsonObject(ResultSet resultSet, ResultSetMetaData metaData, 
                                                   int columnCount, String excludeColumn) throws SQLException {
        JsonObject jsonObject = JsonObject.create();
        
        for (int i = 1; i <= columnCount; i++) {
            String columnName = metaData.getColumnName(i);
            
          
            if (columnName.equals(excludeColumn)) {
                continue;
            }
            
            Object value = resultSet.getObject(i);
           
            if (!resultSet.wasNull()) {
                jsonObject.put(columnName, value);
            }
        }
        
        return jsonObject;
    }

    
    private JsonObject createGroupedDocument(String groupingColumn, Object groupingValue, 
                                           List<JsonObject> childRecords, String itemsFieldName,
                                           List<String> primaryKeyColumns, boolean includeKeyMetadata) {
        JsonObject document = JsonObject.create();

        
        document.put(groupingColumn, groupingValue);
        
        
        document.put(itemsFieldName, childRecords);

        
        if (includeKeyMetadata) {
            document.put("_compositeKeyInfo", JsonObject.create()
                .put("type", "composite")
                .put("allKeyColumns", primaryKeyColumns)
                .put("groupingColumn", groupingColumn)
                .put("totalRecords", childRecords.size()));
        }

        return document;
    }

    
    public Map<String, Object> diagnoseCompositeMigration(Connection mysqlConnection, 
                                                         Collection couchbaseCollection, 
                                                         String tableName,
                                                         List<String> primaryKeyColumns,
                                                         Integer connectionTimeout,
                                                         String testFieldName,
                                                         String timestampFieldName,
                                                         String purposeFieldName,
                                                         String testPurposeValue) {
        
        Map<String, Object> diagnosis = new HashMap<>();
        diagnosis.put("diagnosisTime", new Date());
        diagnosis.put("tableName", tableName);
        diagnosis.put("primaryKeyColumns", primaryKeyColumns);
        
        logger.info("Running composite migration diagnosis for table: {}", tableName);
        
        try {
           
            int actualTimeout = connectionTimeout != null ? connectionTimeout : 2;
            diagnosis.put("mysqlConnectionValid", mysqlConnection.isValid(actualTimeout));
            
          
            String countQuery = "SELECT COUNT(*) as row_count FROM `" + tableName + "`";
            try (Statement stmt = mysqlConnection.createStatement();
                 ResultSet rs = stmt.executeQuery(countQuery)) {
                if (rs.next()) {
                    long rowCount = rs.getLong("row_count");
                    diagnosis.put("tableRowCount", rowCount);
                    diagnosis.put("tableExists", true);
                }
            }
            
            diagnosis.put("isCompositeKey", primaryKeyColumns != null && primaryKeyColumns.size() > 1);
            
           
            if (primaryKeyColumns != null && !primaryKeyColumns.isEmpty()) {
                String defaultGroupingColumn = primaryKeyColumns.get(0);
                diagnosis.put("defaultGroupingColumn", defaultGroupingColumn);
                
                String distinctQuery = "SELECT COUNT(DISTINCT `" + defaultGroupingColumn + "`) as distinct_count FROM `" + tableName + "`";
                try (Statement stmt = mysqlConnection.createStatement();
                     ResultSet rs = stmt.executeQuery(distinctQuery)) {
                    if (rs.next()) {
                        diagnosis.put("distinctGroupingValues", rs.getLong("distinct_count"));
                    }
                }
                
                
                diagnosis.put("groupingSuggestions", analyzeGroupingOptions(mysqlConnection, tableName, primaryKeyColumns));
            }
            
           
            try {
                String testDocId = "connection_test_" + System.currentTimeMillis();
                String actualTestField = testFieldName != null ? testFieldName : "test";
                String actualTimestampField = timestampFieldName != null ? timestampFieldName : "timestamp";
                String actualPurposeField = purposeFieldName != null ? purposeFieldName : "purpose";
                String actualPurposeValue = testPurposeValue != null ? testPurposeValue : "connection_validation";
                
                JsonObject testDoc = JsonObject.create()
                    .put(actualTestField, true)
                    .put(actualTimestampField, System.currentTimeMillis())
                    .put(actualPurposeField, actualPurposeValue);
                couchbaseCollection.upsert(testDocId, testDoc);
                diagnosis.put("couchbaseConnectionValid", true);
                diagnosis.put("testDocumentId", testDocId);
            } catch (Exception e) {
                diagnosis.put("couchbaseConnectionValid", false);
                diagnosis.put("couchbaseError", e.getMessage());
            }
            
           
            String sampleQuery = "SELECT * FROM `" + tableName + "` LIMIT 1";
            try (Statement stmt = mysqlConnection.createStatement();
                 ResultSet rs = stmt.executeQuery(sampleQuery)) {
                if (rs.next()) {
                    ResultSetMetaData metaData = rs.getMetaData();
                    List<String> columnNames = new ArrayList<>();
                    for (int i = 1; i <= metaData.getColumnCount(); i++) {
                        columnNames.add(metaData.getColumnName(i));
                    }
                    diagnosis.put("tableColumns", columnNames);
                    diagnosis.put("hasSampleData", true);
                    
                   
                    diagnosis.put("sampleDataTypes", analyzeDataTypes(rs, metaData));
                } else {
                    diagnosis.put("hasSampleData", false);
                }
            }
            
            diagnosis.put("diagnosisStatus", "COMPLETED");
            
        } catch (Exception e) {
            diagnosis.put("diagnosisStatus", "FAILED");
            diagnosis.put("diagnosisError", e.getMessage());
            logger.error("Diagnosis failed for table {}: {}", tableName, e.getMessage());
        }
        
        logger.info("Diagnosis results for {}: {}", tableName, diagnosis);
        return diagnosis;
    }


    public Map<String, Object> diagnoseCompositeMigration(Connection mysqlConnection, 
                                                         Collection couchbaseCollection, 
                                                         String tableName,
                                                         List<String> primaryKeyColumns) {
        return diagnoseCompositeMigration(mysqlConnection, couchbaseCollection, tableName, primaryKeyColumns, 
                                         null, null, null, null, null);
    }

    
    private Map<String, Object> analyzeGroupingOptions(Connection connection, String tableName, 
                                                      List<String> primaryKeyColumns) throws SQLException {
        Map<String, Object> analysis = new HashMap<>();
        Map<String, Long> distinctCounts = new HashMap<>();
        
        for (String column : primaryKeyColumns) {
            String query = "SELECT COUNT(DISTINCT `" + column + "`) as distinct_count FROM `" + tableName + "`";
            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery(query)) {
                if (rs.next()) {
                    distinctCounts.put(column, rs.getLong("distinct_count"));
                }
            }
        }
        
        analysis.put("distinctCounts", distinctCounts);
        
       
        String suggestedColumn = primaryKeyColumns.get(0); 
        long totalRows = getTableRowCount(connection, tableName);
        
        for (Map.Entry<String, Long> entry : distinctCounts.entrySet()) {
            long distinctCount = entry.getValue();
            double ratio = (double) distinctCount / totalRows;
            
          
            if (ratio > 0.01 && ratio < 0.8) {
                suggestedColumn = entry.getKey();
                break;
            }
        }
        
        analysis.put("suggestedGroupingColumn", suggestedColumn);
        analysis.put("reasoning", "Selected based on optimal data distribution");
        
        return analysis;
    }

   
    private Map<String, String> analyzeDataTypes(ResultSet resultSet, ResultSetMetaData metaData) throws SQLException {
        Map<String, String> dataTypes = new HashMap<>();
        int columnCount = metaData.getColumnCount();
        
        for (int i = 1; i <= columnCount; i++) {
            String columnName = metaData.getColumnName(i);
            String typeName = metaData.getColumnTypeName(i);
            dataTypes.put(columnName, typeName);
        }
        
        return dataTypes;
    }

   
    public Map<String, Object> validateMigrationReadiness(Connection mysqlConnection, 
                                                         Collection couchbaseCollection, 
                                                         String tableName,
                                                         List<String> primaryKeyColumns,
                                                         String groupingColumn) {
        
        Map<String, Object> validation = new HashMap<>();
        validation.put("tableName", tableName);
        validation.put("validationTime", new Date());
        
        try {
            List<String> requirements = new ArrayList<>();
            Map<String, Object> details = new HashMap<>();
            
            
            if (primaryKeyColumns == null || primaryKeyColumns.size() <= 1) {
                requirements.add("Table must have composite primary key (2+ columns)");
            } else {
                details.put("primaryKeyCount", primaryKeyColumns.size());
            }
            
            
            long rowCount = getTableRowCount(mysqlConnection, tableName);
            details.put("rowCount", rowCount);
            if (rowCount == 0) {
                requirements.add("Table must contain data");
            }
            
          
            if (primaryKeyColumns != null && !primaryKeyColumns.isEmpty()) {
                String actualGroupingColumn = groupingColumn != null ? groupingColumn : primaryKeyColumns.get(0);
                
                if (groupingColumn != null && !primaryKeyColumns.contains(groupingColumn)) {
                    requirements.add("Provided grouping column is not part of primary key");
                } else {
                    Set<Object> groupingValues = getDistinctGroupingValues(mysqlConnection, tableName, actualGroupingColumn);
                    details.put("distinctGroupingValues", groupingValues.size());
                    details.put("proposedGroupingColumn", actualGroupingColumn);
                    
                    if (groupingValues.isEmpty()) {
                        requirements.add("Grouping column must have distinct values");
                    }
                    
                    
                    double documentsRatio = (double) groupingValues.size() / rowCount;
                    details.put("documentsRatio", documentsRatio);
                    
                    if (documentsRatio > 0.9) {
                        requirements.add("Grouping may create too many documents (inefficient)");
                    } else if (documentsRatio < 0.01) {
                        requirements.add("Grouping may create very large documents");
                    }
                }
            }
            
            validation.put("requirements", requirements);
            validation.put("isReadyForMigration", requirements.isEmpty());
            validation.put("details", details);
            validation.put("compositeKey", primaryKeyColumns != null && primaryKeyColumns.size() > 1);
            
        } catch (Exception e) {
            validation.put("isReadyForMigration", false);
            validation.put("validationError", e.getMessage());
        }
        
        return validation;
    }

  
    public Map<String, Object> validateMigrationReadiness(Connection mysqlConnection, 
                                                         Collection couchbaseCollection, 
                                                         String tableName,
                                                         List<String> primaryKeyColumns) {
        return validateMigrationReadiness(mysqlConnection, couchbaseCollection, tableName, primaryKeyColumns, null);
    }
}