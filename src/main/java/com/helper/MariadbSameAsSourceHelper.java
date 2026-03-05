

package com.helper;

import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.manager.bucket.BucketSettings;
import com.couchbase.client.java.manager.collection.CollectionSpec;
import com.couchbase.client.core.error.BucketNotFoundException;
import com.service.CouchbaseConnectionService;
import org.springframework.stereotype.Component;
import java.util.List;

@Component
public class MariadbSameAsSourceHelper {

    private final CouchbaseConnectionService couchbaseConnectionService;

    public MariadbSameAsSourceHelper(CouchbaseConnectionService couchbaseConnectionService) {
        this.couchbaseConnectionService = couchbaseConnectionService;
        System.out.println(" MySQLSameAsSourceHelper initialized!");
        System.out.println("   Using existing CouchbaseConnectionService");
    }

   
    public String createSameAsSource(String databaseName, String tableName) {
        return createSameAsSource(databaseName, tableName, 100);
    }

    
    public String createSameAsSource(String databaseName, String tableName, int ramQuotaMB) {
        System.out.println(" SAME_AS_SOURCE: MySQL " + databaseName + "." + tableName + 
                         " → Couchbase " + databaseName + "." + databaseName + "." + tableName);
        
        try {
            
            if (!couchbaseConnectionService.isConnected()) {
                throw new RuntimeException(
                    " Couchbase not connected. " +
                    "Please connect first using: POST /api/couchbase/connect"
                );
            }
            
           
            Cluster cluster = couchbaseConnectionService.getCluster();
            System.out.println(" Connected to Couchbase cluster");
            
            
            boolean bucketCreated = false;
            try {
                cluster.buckets().getBucket(databaseName);
                System.out.println(" Bucket already exists: '" + databaseName + "'");
            } catch (BucketNotFoundException e) {
                System.out.println(" Creating bucket: '" + databaseName + "' (" + ramQuotaMB + "MB RAM)");
                
                BucketSettings bucketSettings = BucketSettings.create(databaseName)
                        .ramQuotaMB(ramQuotaMB);
                cluster.buckets().createBucket(bucketSettings);
                
                bucketCreated = true;
                System.out.println("Created bucket: '" + databaseName + "'");
                
               
                Thread.sleep(3000);
            }
            
            
            Bucket bucket = cluster.bucket(databaseName);
            
            
            if (bucketCreated) {
                try {
                    bucket.waitUntilReady(java.time.Duration.ofSeconds(10));
                    System.out.println(" Bucket is ready: '" + databaseName + "'");
                } catch (Exception e) {
                    System.out.println(" Bucket might not be fully ready yet: " + e.getMessage());
                }
            }
            
            
            boolean scopeCreated = false;
            try {
                bucket.collections().createScope(databaseName);
                scopeCreated = true;
                System.out.println(" Created scope: '" + databaseName + "'");
            } catch (Exception e) {
               
                System.out.println(" Scope already exists: '" + databaseName + "'");
            }
            
           
            boolean collectionCreated = false;
            try {
                bucket.collections().createCollection(
                    CollectionSpec.create(tableName, databaseName)
                );
                collectionCreated = true;
                System.out.println(" Created collection: '" + tableName + "' in scope: '" + databaseName + "'");
            } catch (Exception e) {
                
                System.out.println(" Collection already exists: '" + tableName + "'");
            }
            
           
            String message = " SAME_AS_SOURCE structure " + 
                (bucketCreated ? "created" : "already exists") + ": " +
                "Bucket='" + databaseName + "', " +
                "Scope='" + databaseName + "', " +
                "Collection='" + tableName + "'" +
                (bucketCreated ? " (" + ramQuotaMB + "MB RAM)" : "");
            
            System.out.println(message);
            return message;
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Operation interrupted", e);
        } catch (Exception e) {
            System.err.println(" Failed to create SAME_AS_SOURCE structure: " + e.getMessage());
            throw new RuntimeException(
                "Failed to create Couchbase SAME_AS_SOURCE structure for " + 
                databaseName + "." + tableName + ": " + e.getMessage(), 
                e
            );
        }
    }
    
    
    
    
    
    
    public String checkSameAsSourceExists(String databaseName, String tableName) {
        try {
            if (!couchbaseConnectionService.isConnected()) {
                return "Couchbase not connected";
            }
            
            Cluster cluster = couchbaseConnectionService.getCluster();
            
           
            try {
                cluster.buckets().getBucket(databaseName);
            } catch (BucketNotFoundException e) {
                return "Bucket '" + databaseName + "' does not exist";
            }
            
            
            Bucket bucket = cluster.bucket(databaseName);
            List<String> scopes = couchbaseConnectionService.getScopes(databaseName);
            if (!scopes.contains(databaseName)) {
                return "Scope '" + databaseName + "' does not exist in bucket '" + databaseName + "'";
            }
            
           
            List<String> collections = couchbaseConnectionService.getCollections(databaseName, databaseName);
            if (!collections.contains(tableName)) {
                return "Collection '" + tableName + "' does not exist in scope '" + databaseName + "'";
            }
            
            return "SAME_AS_SOURCE structure exists: " +
                   "Bucket='" + databaseName + "', " +
                   "Scope='" + databaseName + "', " +
                   "Collection='" + tableName + "'";
            
        } catch (Exception e) {
            return "Check failed: " + e.getMessage();
        }
    }
}














