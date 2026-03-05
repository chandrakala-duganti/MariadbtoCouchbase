package com.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;
import com.couchbase.client.java.Cluster;

@Component
public class NetworkMonitor {
    private static final Logger logger = LoggerFactory.getLogger(NetworkMonitor.class);
    
    private static final long INITIAL_RETRY_DELAY_MS = 1000; // 1 second
    private static final long MAX_RETRY_DELAY_MS = 30000; // 30 seconds
    
    /**
     * Check if MariaDB connection is alive
     */
    public boolean isMariaDBHealthy(Connection conn) {
        if (conn == null) return false;
        
        try {
            return conn.isValid(5); // 5 second timeout
        } catch (SQLException e) {
            logger.warn("⚠️ MariaDB health check failed: {}", e.getMessage());
            return false;
        }
    }
    
    /**
     * Check if Couchbase cluster is reachable
     */
    public boolean isCouchbaseHealthy(Cluster cluster) {
        if (cluster == null) return false;
        
        try {
            cluster.diagnostics();
            return true;
        } catch (Exception e) {
            logger.warn("⚠️ Couchbase health check failed: {}", e.getMessage());
            return false;
        }
    }
    
    /**
     * Wait for MariaDB connection to recover
     */
    public void waitForMariaDBRecovery(Connection conn) {
        long retryDelay = INITIAL_RETRY_DELAY_MS;
        int attempt = 0;
        
        while (!isMariaDBHealthy(conn)) {
            attempt++;
            logger.warn("🔄 MariaDB unreachable. Attempt {}, retrying in {}ms...", 
                       attempt, retryDelay);
            
            try {
                Thread.sleep(retryDelay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            
            // Exponential backoff with max cap
            retryDelay = Math.min(retryDelay * 2, MAX_RETRY_DELAY_MS);
        }
        
        logger.info("✅ MariaDB connection recovered after {} attempts", attempt);
    }
    
    /**
     * Wait for Couchbase cluster to recover
     */
    public void waitForCouchbaseRecovery(Cluster cluster) {
        long retryDelay = INITIAL_RETRY_DELAY_MS;
        int attempt = 0;
        
        while (!isCouchbaseHealthy(cluster)) {
            attempt++;
            logger.warn("🔄 Couchbase unreachable. Attempt {}, retrying in {}ms...", 
                       attempt, retryDelay);
            
            try {
                Thread.sleep(retryDelay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            
            retryDelay = Math.min(retryDelay * 2, MAX_RETRY_DELAY_MS);
        }
        
        logger.info("✅ Couchbase connection recovered after {} attempts", attempt);
    }
    
    /**
     * Detect if exception is network-related
     */
    public boolean isNetworkException(Exception e) {
        String msg = e.getMessage() != null ? e.getMessage().toLowerCase() : "";
        String className = e.getClass().getSimpleName().toLowerCase();
        
        return msg.contains("timeout") ||
               msg.contains("connection") ||
               msg.contains("network") ||
               msg.contains("unreachable") ||
               msg.contains("refused") ||
               className.contains("timeout") ||
               className.contains("connection") ||
               e instanceof java.net.SocketTimeoutException ||
               e instanceof java.net.ConnectException ||
               e instanceof java.net.UnknownHostException;
    }
}