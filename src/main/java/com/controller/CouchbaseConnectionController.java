package com.controller;

import com.dto.CouchbaseConnectionDTO;
import com.service.CouchbaseConnectionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController

@RequestMapping("mariadb/api/couchbase")
@CrossOrigin(origins = "http://localhost:3000")
public class CouchbaseConnectionController {
    private static final Logger logger = LoggerFactory.getLogger(CouchbaseConnectionController.class);

    @Autowired
    private CouchbaseConnectionService couchbaseConnectionService;

    
    @PostMapping("/connect")
    public ResponseEntity<Map<String, Object>> connect(@RequestBody CouchbaseConnectionDTO request) {
        try {
            
            if (request.getConnectionString() == null || request.getConnectionString().trim().isEmpty()) {
                return errorResponse("Connection string is required");
            }
            if (request.getUsername() == null || request.getUsername().trim().isEmpty()) {
                return errorResponse("Username is required");
            }
            if (request.getPassword() == null || request.getPassword().trim().isEmpty()) {
                return errorResponse("Password is required");
            }
            
            logger.info("Attempting to connect to Couchbase: {}", request.getConnectionString());
            
            
            boolean connected = couchbaseConnectionService.connect(
                request.getConnectionString(),
                request.getUsername(), 
                request.getPassword()
            );
            
            
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("message", "Connected to Couchbase successfully!");
            response.put("connectionString", request.getConnectionString());
            response.put("clusterInfo", "Couchbase cluster connected");
            
            logger.info("Couchbase connection successful for: {}", request.getConnectionString());
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            logger.error("Connection failed for {}: {}", request.getConnectionString(), e.getMessage());
            
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("message", "Connection failed: " + e.getMessage());
            response.put("connectionString", request.getConnectionString());
            return ResponseEntity.status(500).body(response);
        }
    }

    
    @GetMapping("/buckets")
    public ResponseEntity<Map<String, Object>> getAllBuckets() {
        if (!couchbaseConnectionService.isConnected()) {
            return errorResponse("Not connected to Couchbase. Please connect first.");
        }
        
        try {
            List<String> buckets = couchbaseConnectionService.getAllBuckets();
            
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("buckets", buckets);
            response.put("count", buckets.size());
            response.put("message", "Found " + buckets.size() + " buckets");
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            logger.error("Failed to fetch buckets: {}", e.getMessage());
            return errorResponse("Failed to fetch buckets: " + e.getMessage());
        }
    }

    
    @GetMapping("/scopes")
    public ResponseEntity<Map<String, Object>> getScopes(@RequestParam String bucket) {
        if (!couchbaseConnectionService.isConnected()) {
            return errorResponse("Not connected to Couchbase. Please connect first.");
        }
        
        try {
            List<String> scopes = couchbaseConnectionService.getScopes(bucket);
            
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("bucket", bucket);
            response.put("scopes", scopes);
            response.put("count", scopes.size());
            response.put("message", "Found " + scopes.size() + " scopes in bucket '" + bucket + "'");
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            logger.error("Failed to fetch scopes for bucket {}: {}", bucket, e.getMessage());
            return errorResponse("Failed to fetch scopes for bucket '" + bucket + "': " + e.getMessage());
        }
    }

   
    @GetMapping("/collections")
    public ResponseEntity<Map<String, Object>> getCollections(@RequestParam String bucket, 
                                                            @RequestParam String scope) {
        if (!couchbaseConnectionService.isConnected()) {
            return errorResponse("Not connected to Couchbase. Please connect first.");
        }
        
        try {
            List<String> collections = couchbaseConnectionService.getCollections(bucket, scope);
            
            Map<String, Object> response = new HashMap<>();
            response.put("success", true);
            response.put("bucket", bucket);
            response.put("scope", scope);
            response.put("collections", collections);
            response.put("count", collections.size());
            response.put("message", "Found " + collections.size() + " collections in scope '" + scope + "'");
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            logger.error("Failed to fetch collections for bucket {} and scope {}: {}", bucket, scope, e.getMessage());
            return errorResponse("Failed to fetch collections: " + e.getMessage());
        }
    }

    private ResponseEntity<Map<String, Object>> errorResponse(String message) {
        Map<String, Object> response = new HashMap<>();
        response.put("success", false);
        response.put("message", message);
        return ResponseEntity.status(400).body(response);
    }
}