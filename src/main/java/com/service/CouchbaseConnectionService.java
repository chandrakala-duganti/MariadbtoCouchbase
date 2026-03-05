






package com.service;

import com.couchbase.client.core.env.TimeoutConfig;
import com.couchbase.client.core.env.SecurityConfig;
import com.couchbase.client.java.env.ClusterEnvironment;
import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.manager.bucket.BucketSettings;
import com.couchbase.client.java.ClusterOptions;
import com.dto.CouchbaseConnectionDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;

@Service
public class CouchbaseConnectionService {
    private static final Logger logger = LoggerFactory.getLogger(CouchbaseConnectionService.class);
    
    private Cluster cluster;
    private ClusterEnvironment environment;
    private CouchbaseConnectionDTO currentConnection;
    
   
    private static final Duration DEFAULT_KV_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofSeconds(75);
    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration DEFAULT_MANAGEMENT_TIMEOUT = Duration.ofSeconds(75);
    
   
    private static final Duration MIGRATION_KV_TIMEOUT = Duration.ofSeconds(150);     
    private static final Duration MIGRATION_QUERY_TIMEOUT = Duration.ofSeconds(180);   
    private static final Duration MIGRATION_CONNECT_TIMEOUT = Duration.ofSeconds(15);  
    private static final Duration MIGRATION_MANAGEMENT_TIMEOUT = Duration.ofSeconds(120); 
    
   
    public boolean connect(String connectionString, String username, String password) {
        try {
           
            if (connectionString == null || connectionString.trim().isEmpty()) {
                throw new IllegalArgumentException("Connection string is required");
            }
            if (username == null || username.trim().isEmpty()) {
                throw new IllegalArgumentException("Username is required");
            }
            if (password == null || password.trim().isEmpty()) {
                throw new IllegalArgumentException("Password is required");
            }
            
           
            disconnect();
            
            logger.info("Connecting to Couchbase: {}", connectionString);
            
          
            boolean isSecureConnection = connectionString.startsWith("couchbases://");
            logger.info("Connection type: {} (secure: {})", 
                isSecureConnection ? "couchbases://" : "couchbase://", isSecureConnection);
            
            
            environment = createEnvironment(isSecureConnection, DEFAULT_KV_TIMEOUT, DEFAULT_QUERY_TIMEOUT,
                                          DEFAULT_CONNECT_TIMEOUT, DEFAULT_MANAGEMENT_TIMEOUT);
            
           
            cluster = Cluster.connect(
                connectionString, 
                ClusterOptions.clusterOptions(username, password)
                    .environment(environment)
            );
            
            
            cluster.ping();
            
          
            currentConnection = new CouchbaseConnectionDTO(connectionString, username, password);
            
            logger.info(" Successfully connected to Couchbase cluster: {}", connectionString);
            logger.info(" Timeout configuration: KV={}s, Query={}s, Connect={}s", 
                DEFAULT_KV_TIMEOUT.getSeconds(), DEFAULT_QUERY_TIMEOUT.getSeconds(), DEFAULT_CONNECT_TIMEOUT.getSeconds());
            logger.info(" Secure (TLS) Connection: {}", isSecureConnection);
            
            return true;
            
        } catch (Exception e) {
            logger.error(" Couchbase connection failed: {}", e.getMessage(), e);
            cluster = null;
            currentConnection = null;
            throw new RuntimeException("Couchbase connection failed: " + e.getMessage(), e);
        }
    }

    
    private ClusterEnvironment createEnvironment(boolean isSecure, 
                                                 Duration kvTimeout, 
                                                 Duration queryTimeout,
                                                 Duration connectTimeout,
                                                 Duration managementTimeout) {
        ClusterEnvironment.Builder envBuilder = ClusterEnvironment.builder()
            .timeoutConfig(TimeoutConfig
                .kvTimeout(kvTimeout)
                .queryTimeout(queryTimeout)
                .connectTimeout(connectTimeout)
                .managementTimeout(managementTimeout)
                .analyticsTimeout(Duration.ofSeconds(120))
                .searchTimeout(Duration.ofSeconds(30)));
        
        
        if (isSecure) {
            logger.info("Configuring TLS for secure connection...");
            envBuilder.securityConfig(
                SecurityConfig.enableTls(true)
                   
            );
        }
        
        return envBuilder.build();
    }

   
    public void reconnectWithMigrationTimeouts() {
        if (currentConnection == null) {
            throw new IllegalStateException("No previous connection exists. Please connect first.");
        }
        
        logger.info("🔄 Reconnecting with migration timeouts...");
        
        try {
           
            boolean isSecureConnection = currentConnection.getConnectionString().startsWith("couchbases://");
            
           
            disconnect();
           
            environment = createEnvironment(isSecureConnection, MIGRATION_KV_TIMEOUT, MIGRATION_QUERY_TIMEOUT,
                                          MIGRATION_CONNECT_TIMEOUT, MIGRATION_MANAGEMENT_TIMEOUT);
            
           
            cluster = Cluster.connect(
                currentConnection.getConnectionString(),
                ClusterOptions.clusterOptions(
                    currentConnection.getUsername(), 
                    currentConnection.getPassword()
                ).environment(environment)
            );
            
           
            cluster.ping();
            
            logger.info(" Reconnected with MIGRATION timeouts:");
            logger.info("   - KV Timeout: {}s", MIGRATION_KV_TIMEOUT.getSeconds());
            logger.info("   - Query Timeout: {}s", MIGRATION_QUERY_TIMEOUT.getSeconds());
            logger.info("   - Connect Timeout: {}s", MIGRATION_CONNECT_TIMEOUT.getSeconds());
            logger.info("   - Management Timeout: {}s", MIGRATION_MANAGEMENT_TIMEOUT.getSeconds());
            logger.info("   - Secure (TLS) Connection: {}", isSecureConnection);
            
        } catch (Exception e) {
            logger.error(" Failed to reconnect with migration timeouts: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to reconnect with migration timeouts: " + e.getMessage(), e);
        }
    }

    
    public void reconnectWithDefaultTimeouts() {
        if (currentConnection == null) {
            throw new IllegalStateException("No previous connection exists. Please connect first.");
        }
        
        logger.info(" Reconnecting with default timeouts...");
        
        try {
           
            connect(
                currentConnection.getConnectionString(),
                currentConnection.getUsername(),
                currentConnection.getPassword()
            );
            
            logger.info(" Reconnected with DEFAULT timeouts:");
            logger.info("   - KV Timeout: {}s", DEFAULT_KV_TIMEOUT.getSeconds());
            logger.info("   - Query Timeout: {}s", DEFAULT_QUERY_TIMEOUT.getSeconds());
            
        } catch (Exception e) {
            logger.error(" Failed to reconnect with default timeouts: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to reconnect with default timeouts: " + e.getMessage(), e);
        }
    }

    public void disconnect() {
        if (cluster != null) {
            try {
                cluster.disconnect();
                logger.info("Disconnected from Couchbase");
            } catch (Exception e) {
                logger.warn("Error during disconnect: {}", e.getMessage());
            } finally {
                cluster = null;
            }
        }
        
        if (environment != null) {
            try {
                environment.shutdown();
            } catch (Exception e) {
                logger.warn("Error shutting down environment: {}", e.getMessage());
            } finally {
                environment = null;
            }
        }
    }

    public boolean isConnected() {
        if (cluster == null) return false;
        try {
            cluster.ping();
            return true;
        } catch (Exception e) {
            logger.warn("Connection health check failed: {}", e.getMessage());
            return false;
        }
    }

   
    public List<String> getAllBuckets() {
        checkConnection();
        try {
            List<String> buckets = cluster.buckets()
                    .getAllBuckets()
                    .values()
                    .stream()
                    .map(BucketSettings::name)
                    .collect(Collectors.toList());
            
            logger.info("Found {} buckets: {}", buckets.size(), buckets);
            return buckets;
            
        } catch (Exception e) {
            throw new RuntimeException("Failed to fetch buckets: " + e.getMessage(), e);
        }
    }

    
    public List<String> getScopes(String bucketName) {
        checkConnection();

        if (!bucketExistsSafe(bucketName)) return List.of();

        try {
            Bucket bucket = cluster.bucket(bucketName);
            bucket.waitUntilReady(Duration.ofSeconds(10));

            return bucket.collections()
                    .getAllScopes()
                    .stream()
                    .map(scope -> scope.name())
                    .collect(Collectors.toList());

        } catch (Exception e) {
            throw new RuntimeException(
                "Failed to fetch scopes for bucket '" + bucketName + "': " + e.getMessage(), e
            );
        }
    }

    
    public List<String> getCollections(String bucketName, String scopeName) {
        checkConnection();

        if (!bucketExistsSafe(bucketName)) return List.of();

        try {
            Bucket bucket = cluster.bucket(bucketName);
            bucket.waitUntilReady(Duration.ofSeconds(10));

            return bucket.collections()
                    .getScope(scopeName)
                    .collections()
                    .stream()
                    .map(c -> c.name())
                    .collect(Collectors.toList());

        } catch (Exception e) {
            throw new RuntimeException(
                "Failed to fetch collections for bucket '" + bucketName + "' and scope '" + scopeName + "': " + e.getMessage(), e
            );
        }
    }

    public CouchbaseConnectionDTO getCurrentConnection() {
        return currentConnection;
    }

    public Cluster getCluster() {
        checkConnection();
        return cluster;
    }

    private void checkConnection() {
        if (!isConnected()) {
            throw new IllegalStateException("Not connected to Couchbase. Please connect first.");
        }
    }
    
    public boolean bucketExistsSafe(String bucketName) {
        try {
            return cluster != null
                && cluster.buckets()
                          .getAllBuckets()
                          .containsKey(bucketName);
        } catch (Exception e) {
            logger.warn("Bucket existence check failed for '{}'", bucketName);
            return false;
        }
    }
    
    
    public void logCurrentTimeouts() {
        if (cluster != null && cluster.environment() != null) {
            try {
                TimeoutConfig timeoutConfig = cluster.environment().timeoutConfig();
                logger.info(" Current timeout configuration:");
                logger.info("   - KV Timeout: {}s ({}ms)", 
                    timeoutConfig.kvTimeout().getSeconds(), 
                    timeoutConfig.kvTimeout().toMillis());
                logger.info("   - Query Timeout: {}s ({}ms)", 
                    timeoutConfig.queryTimeout().getSeconds(), 
                    timeoutConfig.queryTimeout().toMillis());
                logger.info("   - Connect Timeout: {}s ({}ms)", 
                    timeoutConfig.connectTimeout().getSeconds(), 
                    timeoutConfig.connectTimeout().toMillis());
                logger.info("   - Management Timeout: {}s ({}ms)", 
                    timeoutConfig.managementTimeout().getSeconds(), 
                    timeoutConfig.managementTimeout().toMillis());
            } catch (Exception e) {
                logger.debug("Could not log timeout config: {}", e.getMessage());
            }
        } else {
            logger.warn("No active cluster connection to check timeouts");
        }
    }
    
   
    public boolean isUsingMigrationTimeouts() {
        if (cluster != null && cluster.environment() != null) {
            try {
                Duration currentKvTimeout = cluster.environment().timeoutConfig().kvTimeout();
                return currentKvTimeout.equals(MIGRATION_KV_TIMEOUT);
            } catch (Exception e) {
                logger.debug("Could not check timeout configuration: {}", e.getMessage());
            }
        }
        return false;
    }
    
    
    public boolean connectSimple(String connectionString, String username, String password) {
        try {
            disconnect();
            
            logger.info("Connecting to Couchbase (simple mode): {}", connectionString);
            
           
            cluster = Cluster.connect(connectionString, username, password);
            
            cluster.ping();
            currentConnection = new CouchbaseConnectionDTO(connectionString, username, password);
            
            logger.info(" Successfully connected to Couchbase (simple mode)");
            return true;
            
        } catch (Exception e) {
            logger.error(" Simple connection failed: {}", e.getMessage(), e);
            throw new RuntimeException("Simple connection failed: " + e.getMessage(), e);
        }
    }
    
    
    public boolean isSecureConnection() {
        if (currentConnection == null || currentConnection.getConnectionString() == null) {
            return false;
        }
        return currentConnection.getConnectionString().startsWith("couchbases://");
    }
}