



package com.service;

import com.couchbase.client.java.Collection;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import com.model.Relationship;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class ManyToManyRelationshipService {
    private static final Logger logger = LoggerFactory.getLogger(ManyToManyRelationshipService.class);

    
    public boolean processManyToManyRelationshipOptimized(Connection mysqlConnection,
            Collection couchbaseCollection,
            Map<String, Map<String, JsonObject>> allTableDocuments,
            Map<String, Map<String, JsonObject>> originalTableData, 
            Relationship relationship) {

        String junctionTable = relationship.getJunctionTable();
        String parentTable = relationship.getParentTable();
        String childTable = relationship.getChildTable();

        logger.info(" Processing MANY_TO_MANY with EXACT table names: {} <-> {} via {}", 
                parentTable, childTable, junctionTable);

        
        Map<String, JsonObject> parentDocuments = allTableDocuments.get(parentTable);
        Map<String, JsonObject> childDocuments = allTableDocuments.get(childTable);
        Map<String, JsonObject> junctionDocuments = allTableDocuments.get(junctionTable);

        if (parentDocuments == null || childDocuments == null || junctionDocuments == null) {
            logger.error(" Missing data for MANY_TO_MANY relationship");
            return false;
        }

       
        Map<String, String> junctionForeignKeys = detectJunctionForeignKeys(mysqlConnection, junctionTable);
        
        String parentFk = junctionForeignKeys.get(parentTable);
        String childFk = junctionForeignKeys.get(childTable);
        if (parentFk == null) parentFk = junctionForeignKeys.get(parentTable.toLowerCase());
        if (childFk == null) childFk = junctionForeignKeys.get(childTable.toLowerCase());

        if (parentFk == null || childFk == null) {
            logger.warn(" Could not detect all foreign keys in junction table: {} (parentFk: {}, childFk: {})",
                    junctionTable, parentFk, childFk);
            return false;
        }

        logger.info(" Detected foreign keys - Parent FK: {}, Child FK: {}", parentFk, childFk);

        
        boolean parentToChildSuccess = processParentToChildRelationship(
                couchbaseCollection, parentDocuments, childDocuments, junctionDocuments, 
                originalTableData, 
                relationship, parentTable, childTable, parentFk, childFk);

        boolean childToParentSuccess = processChildToParentRelationship(
                couchbaseCollection, childDocuments, parentDocuments, junctionDocuments, 
                originalTableData, 
                relationship, childTable, parentTable, childFk, parentFk);

        logger.info(" MANY_TO_MANY completed - Parent->Child: {}, Child->Parent: {}", 
                parentToChildSuccess, childToParentSuccess);
        
        return parentToChildSuccess || childToParentSuccess;
    }

    
    private boolean processParentToChildRelationship(Collection couchbaseCollection,
            Map<String, JsonObject> parentDocuments,
            Map<String, JsonObject> childDocuments,
            Map<String, JsonObject> junctionDocuments,
            Map<String, Map<String, JsonObject>> originalTableData, 
            Relationship relationship, String parentTable, String childTable,
            String parentFk, String childFk) {

        String relationshipField = getPluralForm(childTable);
        Map<String, List<JsonObject>> parentToChildren = new HashMap<>();

        logger.info(" Processing {} -> {} with field: {}", parentTable, childTable, relationshipField);

      
        Map<String, JsonObject> originalChildDocuments = originalTableData.get(childTable);
        logger.info(" Using {} original {} documents for embedding", 
                originalChildDocuments != null ? originalChildDocuments.size() : 0, childTable);

        int processedRelationships = 0;
        int skippedRelationships = 0;

        
        for (JsonObject junctionDoc : junctionDocuments.values()) {
           
            String parentIdValue = extractIdValue(junctionDoc, parentFk);
            String childIdValue = extractIdValue(junctionDoc, childFk);

            if (parentIdValue != null && childIdValue != null) {
               
                String parentId = parentIdValue;
                String childId = childIdValue;

                if (parentDocuments.containsKey(parentId) && childDocuments.containsKey(childId)) {
                   
                    JsonObject originalChildDoc = originalChildDocuments != null ? 
                            originalChildDocuments.get(childId) : null;
                    if (originalChildDoc == null) {
                        logger.warn(" Original document not found for {}[{}], using current", childTable, childId);
                        originalChildDoc = childDocuments.get(childId);
                    }
                    
                    JsonObject cleanChild = createCleanEmbeddedData(originalChildDoc);
                    
                    
                    addJunctionMetadata(cleanChild, junctionDoc, parentFk, childFk);
                    
                    parentToChildren.computeIfAbsent(parentId, k -> new ArrayList<>()).add(cleanChild);
                    processedRelationships++;
                    
                    logger.debug("Embedded clean {} data into {}[{}]", childTable, parentTable, parentId);
                } else {
                    skippedRelationships++;
                    logger.debug(" Skipped - Parent: {} (exists: {}), Child: {} (exists: {})", 
                            parentId, parentDocuments.containsKey(parentId), 
                            childId, childDocuments.containsKey(childId));
                }
            }
        }

        logger.info("Relationship mapping - Processed: {}, Skipped: {}, Parent documents to update: {}", 
                processedRelationships, skippedRelationships, parentToChildren.size());

        if (parentToChildren.isEmpty()) {
            logger.info("No relationships found for {} -> {}", parentTable, childTable);
            return false;
        }

        return embedRelationships(couchbaseCollection, parentDocuments, parentToChildren, relationshipField, parentTable);
    }

   
    private boolean processChildToParentRelationship(Collection couchbaseCollection,
            Map<String, JsonObject> childDocuments,
            Map<String, JsonObject> parentDocuments,
            Map<String, JsonObject> junctionDocuments,
            Map<String, Map<String, JsonObject>> originalTableData, 
            Relationship relationship, String childTable, String parentTable,
            String childFk, String parentFk) {

        String relationshipField = getPluralForm(parentTable);
        Map<String, List<JsonObject>> childToParents = new HashMap<>();

        logger.info(" Processing {} -> {} with field: {}", childTable, parentTable, relationshipField);

       
        Map<String, JsonObject> originalParentDocuments = originalTableData.get(parentTable);
        logger.info("Using {} original {} documents for embedding", 
                originalParentDocuments != null ? originalParentDocuments.size() : 0, parentTable);

        int processedRelationships = 0;
        int skippedRelationships = 0;

        for (JsonObject junctionDoc : junctionDocuments.values()) {
            String parentIdValue = extractIdValue(junctionDoc, parentFk);
            String childIdValue = extractIdValue(junctionDoc, childFk);

            if (parentIdValue != null && childIdValue != null) {
                String childId = childIdValue;
                String parentId = parentIdValue;

                if (childDocuments.containsKey(childId) && parentDocuments.containsKey(parentId)) {
                    
                    JsonObject originalParentDoc = originalParentDocuments != null ? 
                            originalParentDocuments.get(parentId) : null;
                    if (originalParentDoc == null) {
                        logger.warn(" Original document not found for {}[{}], using current", parentTable, parentId);
                        originalParentDoc = parentDocuments.get(parentId);
                    }
                    
                    JsonObject cleanParent = createCleanEmbeddedData(originalParentDoc);
                    
                    
                    addJunctionMetadata(cleanParent, junctionDoc, parentFk, childFk);
                    
                    childToParents.computeIfAbsent(childId, k -> new ArrayList<>()).add(cleanParent);
                    processedRelationships++;
                    
                    logger.debug("Embedded clean {} data into {}[{}]", parentTable, childTable, childId);
                } else {
                    skippedRelationships++;
                    logger.debug(" Skipped - Child: {} (exists: {}), Parent: {} (exists: {})", 
                            childId, childDocuments.containsKey(childId), 
                            parentId, parentDocuments.containsKey(parentId));
                }
            }
        }

        logger.info("Relationship mapping - Processed: {}, Skipped: {}, Child documents to update: {}", 
                processedRelationships, skippedRelationships, childToParents.size());

        if (childToParents.isEmpty()) {
            logger.info(" No relationships found for {} -> {}", childTable, parentTable);
            return false;
        }

        return embedRelationships(couchbaseCollection, childDocuments, childToParents, relationshipField, childTable);
    }

    
    private String getPluralForm(String tableName) {
        if (tableName.endsWith("s") || tableName.endsWith("x") || tableName.endsWith("z") || 
            tableName.endsWith("ch") || tableName.endsWith("sh")) {
            return tableName;  
        } else if (tableName.endsWith("y")) {
            return tableName.substring(0, tableName.length() - 1) + "ies"; 
        } else {
            return tableName + "s";  
        }
    }

    
    private String extractIdValue(JsonObject document, String fieldName) {
        if (document == null || fieldName == null) return null;
        
        
        if (document.containsKey(fieldName)) {
            Object value = document.get(fieldName);
            return value != null ? value.toString() : null;
        }
        
        
        for (String field : document.getNames()) {
            if (field.equalsIgnoreCase(fieldName)) {
                Object value = document.get(field);
                return value != null ? value.toString() : null;
            }
        }

       
        String[] fieldVariations = {
            fieldName.toLowerCase(),
            fieldName.toUpperCase(),
            fieldName.replace("_", ""),
            fieldName.toLowerCase().replace("_", "")
        };

        for (String variation : fieldVariations) {
            if (document.containsKey(variation)) {
                Object value = document.get(variation);
                if (value != null) {
                    return value.toString();
                }
            }
        }
        
        logger.debug(" Field '{}' not found in document. Available fields: {}", 
                fieldName, document.getNames());
        return null;
    }

    
    private boolean embedRelationships(Collection couchbaseCollection,
            Map<String, JsonObject> sourceDocuments,
            Map<String, List<JsonObject>> relationshipMap,
            String relationshipField, String sourceTable) {

        int updatedCount = 0;
        int totalRelationshipsAdded = 0;
        int skippedDueToMissingSource = 0;

        for (Map.Entry<String, List<JsonObject>> entry : relationshipMap.entrySet()) {
            String sourceId = entry.getKey();
            List<JsonObject> relatedDocs = entry.getValue();

            if (!sourceDocuments.containsKey(sourceId)) {
                skippedDueToMissingSource++;
                logger.debug(" Source document not found: {}", sourceId);
                continue;
            }

            if (relatedDocs.isEmpty()) {
                logger.debug(" No related documents for: {}", sourceId);
                continue;
            }

            JsonObject sourceDoc = sourceDocuments.get(sourceId);
            
          
            JsonObject updatedDoc = JsonObject.create();
            
            
            for (String field : sourceDoc.getNames()) {
                updatedDoc.put(field, sourceDoc.get(field));
            }
            
           
            JsonArray relatedArray = JsonArray.from(relatedDocs);
            updatedDoc.put(relationshipField, relatedArray);
            
            try {
              
                couchbaseCollection.upsert(sourceId, updatedDoc);
               
                sourceDocuments.put(sourceId, updatedDoc);
                updatedCount++;
                totalRelationshipsAdded += relatedDocs.size();
                
                logger.debug(" Embedded {} {} into {}", relatedDocs.size(), relationshipField, sourceId);
            } catch (Exception e) {
                logger.error(" Failed to update document {}: {}", sourceId, e.getMessage());
            }
        }

        logger.info(" Updated {} {} documents with {} (added {} relationships, skipped {})", 
                updatedCount, sourceTable, relationshipField, totalRelationshipsAdded, skippedDueToMissingSource);
        
        return updatedCount > 0;
    }

   
    private JsonObject createCleanEmbeddedData(JsonObject originalData) {
        JsonObject cleanData = JsonObject.create();
        
        for (String field : originalData.getNames()) {
            Object value = originalData.get(field);
            
            
            if (value != null && 
                !(value instanceof JsonObject) && 
                !(value instanceof JsonArray) &&
                !(value instanceof Map) &&
                !(value instanceof List)) {
                cleanData.put(field, value);
            }
        }
        return cleanData;
    }

    
    private void addJunctionMetadata(JsonObject embeddedData, JsonObject junctionRecord, String... excludeFields) {
        Set<String> excluded = new HashSet<>(Arrays.asList(excludeFields));
        
        for (String field : junctionRecord.getNames()) {
           
            if (excluded.contains(field)) {
                continue;
            }
            
            Object value = junctionRecord.get(field);
            
           
            if (value != null && 
                !(value instanceof JsonObject) && 
                !(value instanceof JsonArray) &&
                !(value instanceof Map) &&
                !(value instanceof List) &&
                !value.toString().trim().isEmpty()) {
                
                embeddedData.put(field, value);
            }
        }
    }

    
    private Map<String, String> detectJunctionForeignKeys(Connection connection, String junctionTable) {
        Map<String, String> foreignKeys = new HashMap<>();

        try {
            DatabaseMetaData metaData = connection.getMetaData();
            String databaseName = connection.getCatalog();

            try (ResultSet importedKeys = metaData.getImportedKeys(databaseName, null, junctionTable)) {
                while (importedKeys.next()) {
                    String fkColumn = importedKeys.getString("FKCOLUMN_NAME");
                    String pkTable = importedKeys.getString("PKTABLE_NAME");
                    if (pkTable != null && !pkTable.trim().isEmpty()) {
                        foreignKeys.put(pkTable, fkColumn);
                      
                        foreignKeys.put(pkTable.toLowerCase(), fkColumn);
                    }
                }
            }
            
            logger.debug(" Foreign keys detected for {}: {}", junctionTable, foreignKeys);
        } catch (SQLException e) {
            logger.error("Error detecting junction foreign keys for table: {}", junctionTable, e);
        }

        return foreignKeys;
    }

    
    private boolean isRelationshipField(String fieldName) {
        if (fieldName == null) return false;

        String lowerField = fieldName.toLowerCase();
        
        return lowerField.startsWith("related_") ||
               lowerField.startsWith("enrolled_") ||
               lowerField.endsWith("_details") ||
               lowerField.endsWith("_items") ||
               lowerField.endsWith("_entities") ||
               lowerField.contains("_list");
    }
}