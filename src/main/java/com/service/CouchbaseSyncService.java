






package com.service;

import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.Scope;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.kv.*;
import com.util.DynamicIdFieldDetector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class CouchbaseSyncService {

    private static final Logger logger = LoggerFactory.getLogger(CouchbaseSyncService.class);

    @Autowired
    private CouchbaseConnectionService couchbaseConnectionService;

   
    private final Map<String, Long> documentCASMap = new ConcurrentHashMap<>();

    
    public boolean documentExists(String bucketName, String scopeName, String collectionName,
                                  String documentId) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            GetOptions options = GetOptions.getOptions().timeout(Duration.ofSeconds(5));
            try {
                collection.get(documentId, options);
                return true;
            } catch (com.couchbase.client.core.error.DocumentNotFoundException e) {
                return false;
            }
        } catch (Exception e) {
            logger.warn(" Error checking document existence {}: {}", documentId, e.getMessage());
            return false;
        }
    }

   
    public void smartInsert(String bucketName, String scopeName, String collectionName,
                            String documentId, Map<String, Object> document, long eventTimestamp) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            JsonObject jsonDoc = JsonObject.from(document);

            
            try {
                collection.insert(documentId, jsonDoc);
                logger.info(" Smart inserted document: {}", documentId);
            } catch (com.couchbase.client.core.error.DocumentExistsException e) {
              
                logger.debug(" Document {} exists, updating", documentId);
                collection.upsert(documentId, jsonDoc);
            }
        } catch (Exception e) {
            logger.error("Error in smartInsert for document {}: {}", documentId, e.getMessage());
            throw new RuntimeException("Failed to smart insert document: " + e.getMessage(), e);
        }
    }

    
    public void insertDocumentWithCAS(String bucketName, String scopeName, String collectionName,
                                      String documentId, Map<String, Object> document, 
                                      long eventTimestamp) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            JsonObject jsonDoc = JsonObject.from(document);

            
            try {
                collection.insert(documentId, jsonDoc);
                logger.info(" CAS Inserted document: {}", documentId);
            } catch (com.couchbase.client.core.error.DocumentExistsException e) {
               
                logger.debug(" Document {} exists, updating", documentId);
                
                
                GetResult result = collection.get(documentId);
                JsonObject existingDoc = result.contentAsObject();
                
               
                for (Map.Entry<String, Object> entry : document.entrySet()) {
                    existingDoc.put(entry.getKey(), entry.getValue());
                }
                
                collection.replace(documentId, existingDoc);
                logger.info(" Updated existing document {}", documentId);
            }
        } catch (Exception e) {
            logger.error(" Error in insertDocumentWithCAS for {}: {}", documentId, e.getMessage());
            throw new RuntimeException("Failed to insert document with CAS: " + e.getMessage(), e);
        }
    }

    
    public void updateIfNewer(String bucketName, String scopeName, String collectionName,
                              String documentId, Map<String, Object> changedFields,
                              long eventTimestamp) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

          
            GetResult result = collection.get(documentId);
            JsonObject existingDoc = result.contentAsObject();
            long existingCas = result.cas();
            
           
            for (Map.Entry<String, Object> entry : changedFields.entrySet()) {
                existingDoc.put(entry.getKey(), entry.getValue());
            }
            
           
            try {
                MutationResult mutationResult = collection.replace(documentId, existingDoc, 
                    ReplaceOptions.replaceOptions().cas(existingCas));
                
               
                String casKey = bucketName + "." + scopeName + "." + collectionName + "." + documentId;
                documentCASMap.put(casKey, mutationResult.cas());
                
                logger.info("✅ Updated document {}", documentId);
            } catch (com.couchbase.client.core.error.CasMismatchException e) {
                
                logger.warn("⚠️ CAS mismatch for {}, concurrent update detected. Retrying...", documentId);
                
               
                retryUpdateIfNewer(bucketName, scopeName, collectionName, documentId, 
                                  changedFields, eventTimestamp);
            }
        } catch (com.couchbase.client.core.error.DocumentNotFoundException e) {
            logger.warn(" Document {} not found for update", documentId);
            // Document doesn't exist, create it
            Map<String, Object> newDocument = new HashMap<>(changedFields);
            insertDocument(bucketName, scopeName, collectionName, documentId, newDocument);
        } catch (Exception e) {
            logger.error(" Error in updateIfNewer for {}: {}", documentId, e.getMessage());
            throw new RuntimeException("Failed to update if newer: " + e.getMessage(), e);
        }
    }

   
    private void retryUpdateIfNewer(String bucketName, String scopeName, String collectionName,
                                   String documentId, Map<String, Object> changedFields,
                                   long eventTimestamp) {
        try {
            Thread.sleep(50);
            
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            
            GetResult result = collection.get(documentId);
            JsonObject existingDoc = result.contentAsObject();
            long existingCas = result.cas();
            
           
            for (Map.Entry<String, Object> entry : changedFields.entrySet()) {
                existingDoc.put(entry.getKey(), entry.getValue());
            }
            
          
            MutationResult mutationResult = collection.replace(documentId, existingDoc, 
                ReplaceOptions.replaceOptions().cas(existingCas));
            
            logger.info("✅ Retry successful for document {}", documentId);
        } catch (Exception e) {
            logger.error("❌ Retry failed for {}: {}", documentId, e.getMessage());
           
            partialUpdateDocument(bucketName, scopeName, collectionName, documentId, changedFields);
        }
    }

   
    public void insertDocument(String bucketName, String scopeName, String collectionName,
                               String documentId, Map<String, Object> document) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

          
            JsonObject jsonDoc = JsonObject.from(document);

            collection.insert(documentId, jsonDoc);
            logger.info("Inserted document: {}", documentId);

        } catch (Exception e) {
            logger.error(" Error inserting document {}: {}", documentId, e.getMessage());
            throw new RuntimeException("Failed to insert document: " + e.getMessage(), e);
        }
    }

   
    public void partialUpdateDocument(String bucketName, String scopeName, String collectionName,
                                      String documentId, Map<String, Object> changedFields) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            int fieldCount = changedFields.size();
            
            if (fieldCount > 16) {
                logger.warn(" {} fields to update (>16 limit), using FULL document update", fieldCount);
                
                GetResult result = collection.get(documentId);
                JsonObject existingDoc = result.contentAsObject();
                
                for (Map.Entry<String, Object> entry : changedFields.entrySet()) {
                    existingDoc.put(entry.getKey(), entry.getValue());
                }
                
                collection.replace(documentId, existingDoc);
                logger.info(" Full document updated: {} ({} fields changed)", documentId, fieldCount);
                
            } else {
                List<MutateInSpec> specs = new ArrayList<>();
                for (Map.Entry<String, Object> entry : changedFields.entrySet()) {
                    specs.add(MutateInSpec.upsert(entry.getKey(), entry.getValue()));
                }

                collection.mutateIn(documentId, specs);
                logger.info(" Partially updated document: {} ({} fields)", documentId, fieldCount);
            }

        } catch (Exception e) {
            logger.error(" Error updating document {}: {}", documentId, e.getMessage(), e);
            throw new RuntimeException("Failed to update document: " + e.getMessage(), e);
        }
    }

   
    public void deleteDocument(String bucketName, String scopeName, String collectionName,
                               String documentId) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            collection.remove(documentId);
            
            
            String casKey = bucketName + "." + scopeName + "." + collectionName + "." + documentId;
            documentCASMap.remove(casKey);
            
            logger.info(" Deleted document: {}", documentId);

        } catch (Exception e) {
            logger.error(" Error deleting document {}: {}", documentId, e.getMessage());
            throw new RuntimeException("Failed to delete document: " + e.getMessage(), e);
        }
    }
    
   
    public void updateDocumentWithCAS(String bucketName, String scopeName, String collectionName,
                                      String documentId, Map<String, Object> document,
                                      long casValue) {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            JsonObject jsonDoc = JsonObject.from(document);

            try {
                if (casValue > 0) {
                   
                    collection.replace(documentId, jsonDoc, 
                        ReplaceOptions.replaceOptions().cas(casValue));
                    logger.info(" Updated document {} with CAS {}", documentId, casValue);
                } else {
                   
                    collection.upsert(documentId, jsonDoc);
                    logger.info(" Upserted document {} (CAS=0)", documentId);
                }
            } catch (com.couchbase.client.core.error.CasMismatchException e) {
                logger.warn(" CAS mismatch for document {}, performing upsert instead", documentId);
                collection.upsert(documentId, jsonDoc);
            } catch (com.couchbase.client.core.error.DocumentNotFoundException e) {
                logger.warn(" Document {} not found, inserting new document", documentId);
                collection.insert(documentId, jsonDoc);
            }

        } catch (Exception e) {
            logger.error(" Error in updateDocumentWithCAS for {}: {}", documentId, e.getMessage());
            throw new RuntimeException("Failed to update document with CAS: " + e.getMessage(), e);
        }
    }

    
    public void addChildToParent(String bucketName, String scopeName, String collectionName,
                                 String parentTable, String parentId, String parentPK,
                                 String childTable, Map<String, Object> childDocument,
                                 Connection conn, String database) throws SQLException {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            GetResult result = collection.get(parentId);
            JsonObject parentDoc = result.contentAsObject();

            JsonArray childArray = getOrCreateChildArray(parentDoc, childTable);
            
            JsonObject childJson = JsonObject.from(childDocument);
            childArray.add(childJson);

            parentDoc.put(childTable, childArray);
            collection.replace(parentId, parentDoc);

            logger.info(" Added child {} to parent {}.{}", childTable, parentTable, parentId);

        } catch (Exception e) {
            logger.error(" Error adding child to parent: {}", e.getMessage());
            throw new RuntimeException("Failed to add child to parent: " + e.getMessage(), e);
        }
    }

    
    public void updateChildInParent(String bucketName, String scopeName, String collectionName,
                                    String parentTable, String parentId, String parentPK,
                                    String childTable, Map<String, Object> childDocument,
                                    Map<String, Object> changedFields,
                                    Connection conn, String database) throws SQLException {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            logger.info(" Updating child in parent: {}.{} -> {}", parentTable, parentId, childTable);

            GetResult result = collection.get(parentId);
            JsonObject parentDoc = result.contentAsObject();

            JsonArray childArray = getChildArrayFlexibly(parentDoc, childTable);
            
            if (childArray == null || childArray.isEmpty()) {
                logger.warn(" Child array '{}' not found or empty in parent {}", childTable, parentId);
                return;
            }

            String childIdField = DynamicIdFieldDetector.determineIdField(conn, database, childTable);
            
            
            Object childId = childDocument.get(childIdField);
            
            if (childId == null) {
                logger.warn(" Cannot find child ID field '{}' in document for table: {}", 
                           childIdField, childTable);
                return;
            }

            logger.debug("   Looking for child with {}={}", childIdField, childId);

            JsonArray newChildArray = JsonArray.create();
            boolean found = false;

            for (int i = 0; i < childArray.size(); i++) {
                JsonObject child = childArray.getObject(i);
                
                if (child.containsKey(childIdField) && childId.equals(child.get(childIdField))) {
                    for (Map.Entry<String, Object> entry : changedFields.entrySet()) {
                        child.put(entry.getKey(), entry.getValue());
                    }
                    found = true;
                    logger.debug("    Updated child {} at index {}", childId, i);
                }
                
                newChildArray.add(child);
            }

            if (!found) {
                logger.warn(" Child with ID {} not found in parent {}", childId, parentId);
                return;
            }

            parentDoc.put(childTable, newChildArray);
            collection.replace(parentId, parentDoc);

            logger.info(" Updated child {} in parent {}.{}", childTable, parentTable, parentId);

        } catch (Exception e) {
            logger.error(" Error updating child in parent: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to update child in parent: " + e.getMessage(), e);
        }
    }

    
    public void removeChildFromParent(String bucketName, String scopeName, String collectionName,
                                      String parentTable, String parentId, String parentPK,
                                      String childTable, Map<String, Object> childDocument,
                                      Connection conn, String database) throws SQLException {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            GetResult result = collection.get(parentId);
            JsonObject parentDoc = result.contentAsObject();

            JsonArray childArray = getChildArrayFlexibly(parentDoc, childTable);
            
            if (childArray == null || childArray.isEmpty()) {
                logger.warn(" Child array '{}' not found or empty in parent {}", childTable, parentId);
                return;
            }

            String childIdField = DynamicIdFieldDetector.determineIdField(conn, database, childTable);
            Object childId = childDocument.get(childIdField);

            int sizeBeforeRemove = childArray.size();
            
            JsonArray newChildArray = JsonArray.create();
            for (int i = 0; i < childArray.size(); i++) {
                JsonObject child = childArray.getObject(i);
                if (!child.containsKey(childIdField) || !childId.equals(child.get(childIdField))) {
                    newChildArray.add(child);
                }
            }

            int sizeAfterRemove = newChildArray.size();

            if (sizeBeforeRemove == sizeAfterRemove) {
                logger.warn(" Child with ID {} not found in parent {}", childId, parentId);
                return;
            }

            parentDoc.put(childTable, newChildArray);
            collection.replace(parentId, parentDoc);

            logger.info(" Removed child {} from parent {}.{} (size: {} -> {})", 
                childTable, parentTable, parentId, sizeBeforeRemove, sizeAfterRemove);

        } catch (Exception e) {
            logger.error(" Error removing child from parent: {}", e.getMessage());
            throw new RuntimeException("Failed to remove child from parent: " + e.getMessage(), e);
        }
    }

    
    public void addGrandchildToGrandparent(String bucketName, String scopeName, String collectionName,
                                           String grandparentTable, String grandparentId, String grandparentPK,
                                           String parentTable, String parentId,
                                           String childTable, Map<String, Object> childDocument,
                                           Connection conn, String database) throws SQLException {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            logger.info(" 3-LEVEL INSERT: Adding {} to {}.{} -> {}.{}", 
                childTable, grandparentTable, grandparentId, parentTable, parentId);

            GetResult result = collection.get(grandparentId);
            JsonObject grandparentDoc = result.contentAsObject();

            JsonArray parentArray = getChildArrayFlexibly(grandparentDoc, parentTable);
            
            if (parentArray == null || parentArray.isEmpty()) {
                logger.warn(" Parent array '{}' not found or empty in grandparent {}", parentTable, grandparentId);
                return;
            }

            String parentIdField = DynamicIdFieldDetector.determineIdField(conn, database, parentTable);
            
            JsonArray newParentArray = JsonArray.create();
            boolean parentFound = false;

            for (int i = 0; i < parentArray.size(); i++) {
                JsonObject parent = parentArray.getObject(i);
                
                if (parent.containsKey(parentIdField) && parentId.equals(parent.get(parentIdField))) {
                    parentFound = true;

                    JsonArray childArray = getOrCreateChildArray(parent, childTable);

                    int sizeBefore = childArray.size();

                    JsonObject childJson = JsonObject.from(childDocument);
                    childArray.add(childJson);

                    int sizeAfter = childArray.size();
                    logger.info("   Added child, array size: {} -> {}", sizeBefore, sizeAfter);

                    parent.put(childTable, childArray);
                }
                
                newParentArray.add(parent);
            }

            if (!parentFound) {
                logger.warn(" Parent with ID {} not found in grandparent {}", parentId, grandparentId);
                return;
            }

            grandparentDoc.put(parentTable, newParentArray);
            collection.replace(grandparentId, grandparentDoc);

            logger.info(" 3-LEVEL INSERT complete: {}.{} -> {}.{} -> {}",
                grandparentTable, grandparentId, parentTable, parentId, childTable);

        } catch (Exception e) {
            logger.error(" Error adding grandchild to grandparent: {}", e.getMessage());
            throw new RuntimeException("Failed to add grandchild to grandparent: " + e.getMessage(), e);
        }
    }

    
    public void updateGrandchildInGrandparent(String bucketName, String scopeName, String collectionName,
                                              String grandparentTable, String grandparentId, String grandparentPK,
                                              String parentTable, String parentId,
                                              String childTable, Map<String, Object> childDocument,
                                              Map<String, Object> changedFields,
                                              Connection conn, String database) throws SQLException {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            logger.info(" 3-LEVEL UPDATE: Updating {} in {}.{} -> {}.{}", 
                childTable, grandparentTable, grandparentId, parentTable, parentId);

            GetResult result = collection.get(grandparentId);
            JsonObject grandparentDoc = result.contentAsObject();

            JsonArray parentArray = getChildArrayFlexibly(grandparentDoc, parentTable);
            
            if (parentArray == null || parentArray.isEmpty()) {
                logger.warn(" Parent array '{}' not found or empty in grandparent {}", parentTable, grandparentId);
                return;
            }

            String parentIdField = DynamicIdFieldDetector.determineIdField(conn, database, parentTable);
            String childIdField = DynamicIdFieldDetector.determineIdField(conn, database, childTable);
            Object childId = childDocument.get(childIdField);

            JsonArray newParentArray = JsonArray.create();
            boolean updated = false;

            for (int i = 0; i < parentArray.size(); i++) {
                JsonObject parent = parentArray.getObject(i);
                
                if (parent.containsKey(parentIdField) && parentId.equals(parent.get(parentIdField))) {
                    JsonArray childArray = getChildArrayFlexibly(parent, childTable);
                    
                    if (childArray == null || childArray.isEmpty()) {
                        logger.warn(" Parent {} has no child array: {}", parentId, childTable);
                        newParentArray.add(parent);
                        continue;
                    }

                    JsonArray newChildArray = JsonArray.create();

                    for (int j = 0; j < childArray.size(); j++) {
                        JsonObject child = childArray.getObject(j);
                        
                        if (child.containsKey(childIdField) && childId.equals(child.get(childIdField))) {
                            for (Map.Entry<String, Object> entry : changedFields.entrySet()) {
                                child.put(entry.getKey(), entry.getValue());
                            }
                            updated = true;
                            logger.info("   Updated child at index {}", j);
                        }
                        
                        newChildArray.add(child);
                    }

                    parent.put(childTable, newChildArray);
                }
                
                newParentArray.add(parent);
            }

            if (!updated) {
                logger.warn(" Child with ID {} not found in parent {} of grandparent {}", 
                    childId, parentId, grandparentId);
                return;
            }

            grandparentDoc.put(parentTable, newParentArray);
            collection.replace(grandparentId, grandparentDoc);

            logger.info(" 3-LEVEL UPDATE complete: {}.{} -> {}.{} -> {} (ID: {})",
                grandparentTable, grandparentId, parentTable, parentId, childTable, childId);

        } catch (Exception e) {
            logger.error(" Failed 3-level update: {}", e.getMessage());
            throw new RuntimeException("Failed 3-level grandchild update", e);
        }
    }

    
    public void removeGrandchildFromGrandparent(String bucketName, String scopeName, String collectionName,
                                                String grandparentTable, String grandparentId, String grandparentPK,
                                                String parentTable, String parentId,
                                                String childTable, Map<String, Object> childDocument,
                                                Connection conn, String database) throws SQLException {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            Bucket bucket = cluster.bucket(bucketName);
            Scope scope = bucket.scope(scopeName);
            Collection collection = scope.collection(collectionName);

            logger.info(" 3-LEVEL DELETE: Removing {} from {}.{} -> {}.{}", 
                childTable, grandparentTable, grandparentId, parentTable, parentId);

            GetResult result = collection.get(grandparentId);
            JsonObject grandparentDoc = result.contentAsObject();

            JsonArray parentArray = getChildArrayFlexibly(grandparentDoc, parentTable);
            
            if (parentArray == null || parentArray.isEmpty()) {
                logger.warn(" Parent array '{}' not found or empty in grandparent {}", parentTable, grandparentId);
                return;
            }

            String parentIdField = DynamicIdFieldDetector.determineIdField(conn, database, parentTable);
            String childIdField = DynamicIdFieldDetector.determineIdField(conn, database, childTable);
            Object childId = childDocument.get(childIdField);

            JsonArray newParentArray = JsonArray.create();
            boolean removed = false;

            for (int i = 0; i < parentArray.size(); i++) {
                JsonObject parent = parentArray.getObject(i);
                
                if (parent.containsKey(parentIdField) && parentId.equals(parent.get(parentIdField))) {
                    JsonArray childArray = getChildArrayFlexibly(parent, childTable);
                    
                    if (childArray == null || childArray.isEmpty()) {
                        logger.warn(" Parent {} has no child array: {}", parentId, childTable);
                        newParentArray.add(parent);
                        continue;
                    }

                    int sizeBefore = childArray.size();

                    JsonArray newChildArray = JsonArray.create();
                    for (int j = 0; j < childArray.size(); j++) {
                        JsonObject child = childArray.getObject(j);
                        if (!child.containsKey(childIdField) || !childId.equals(child.get(childIdField))) {
                            newChildArray.add(child);
                        }
                    }

                    int sizeAfter = newChildArray.size();

                    if (sizeBefore > sizeAfter) {
                        removed = true;
                        logger.info("   Removed child, array size: {} -> {}", sizeBefore, sizeAfter);
                    }

                    parent.put(childTable, newChildArray);
                }
                
                newParentArray.add(parent);
            }

            if (!removed) {
                logger.warn(" Child with ID {} not found in parent {} of grandparent {}", 
                    childId, parentId, grandparentId);
                return;
            }

            grandparentDoc.put(parentTable, newParentArray);
            collection.replace(grandparentId, grandparentDoc);

            logger.info(" 3-LEVEL DELETE complete: {}.{} -> {}.{} -> {}",
                grandparentTable, grandparentId, parentTable, parentId, childTable);

        } catch (Exception e) {
            logger.error(" Error removing grandchild from grandparent: {}", e.getMessage());
            throw new RuntimeException("Failed to remove grandchild from grandparent: " + e.getMessage(), e);
        }
    }

   
    
    
    private JsonArray getOrCreateChildArray(JsonObject parentDoc, String childTable) {
        try {
            if (parentDoc.containsKey(childTable)) {
                return getChildArrayFlexibly(parentDoc, childTable);
            } else {
                return JsonArray.create();
            }
        } catch (Exception e) {
            logger.warn(" Error getting/creating array for {}, creating new: {}", 
                       childTable, e.getMessage());
            return JsonArray.create();
        }
    }
    
   
    public boolean isClusterHealthy() {
        try {
            Cluster cluster = couchbaseConnectionService.getCluster();
            cluster.buckets().getAllBuckets();
            logger.debug(" Couchbase cluster is healthy");
            return true;
        } catch (Exception e) {
            logger.warn(" Couchbase cluster health check failed: {}", e.getMessage());
            return false;
        }
    }
    
    
    private JsonArray getChildArrayFlexibly(JsonObject parentDoc, String fieldName) {
        try {
            if (!parentDoc.containsKey(fieldName)) {
                return JsonArray.create();
            }
            
            Object fieldValue = parentDoc.get(fieldName);
            
            if (fieldValue instanceof JsonArray) {
                return (JsonArray) fieldValue;
            } 
            else if (fieldValue instanceof List) {
                @SuppressWarnings("unchecked")
                List<Object> list = (List<Object>) fieldValue;
                JsonArray array = JsonArray.create();
                for (Object item : list) {
                    if (item instanceof Map) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> map = (Map<String, Object>) item;
                        array.add(JsonObject.from(map));
                    } else {
                        array.add(item);
                    }
                }
                logger.debug(" Converted List to JsonArray for field: {}", fieldName);
                return array;
            }
            else if (fieldValue instanceof JsonObject) {
                JsonArray array = JsonArray.create();
                array.add(fieldValue);
                logger.info(" Converted single JsonObject to array for field: {}", fieldName);
                return array;
            }
            else if (fieldValue instanceof Map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> map = (Map<String, Object>) fieldValue;
                JsonArray array = JsonArray.create();
                array.add(JsonObject.from(map));
                logger.info(" Converted single Map to array for field: {}", fieldName);
                return array;
            }
            else {
                logger.error(" Field '{}' contains scalar value, not array: {} (Type: {})", 
                           fieldName, fieldValue, fieldValue.getClass().getSimpleName());
                return JsonArray.create();
            }
            
        } catch (Exception e) {
            logger.error("Error getting array for field '{}': {}", fieldName, e.getMessage());
            return JsonArray.create();
        }
    }
}