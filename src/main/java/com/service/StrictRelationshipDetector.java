package com.service;

import com.model.Relationship;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.sql.*;
import java.util.*;


@Service
public class StrictRelationshipDetector {
    
    private static final Logger logger = LoggerFactory.getLogger(StrictRelationshipDetector.class);
    
   
    public Map<String, Relationship> detectAllRelationships(
            Connection connection,
            String database,
            List<String> tables) throws SQLException {
        
        logger.info("🔍 Detecting relationships in database: {}", database);
        
        Map<String, Relationship> relationships = new HashMap<>();
        
        
        String query = 
            "SELECT " +
            "    kcu.TABLE_NAME as child_table, " +
            "    kcu.COLUMN_NAME as child_fk, " +
            "    kcu.REFERENCED_TABLE_NAME as parent_table, " +
            "    kcu.REFERENCED_COLUMN_NAME as parent_pk, " +
            "    kcu.CONSTRAINT_NAME as constraint_name " +
            "FROM information_schema.KEY_COLUMN_USAGE kcu " +
            "WHERE kcu.TABLE_SCHEMA = ? " +
            "  AND kcu.REFERENCED_TABLE_NAME IS NOT NULL " +
            "ORDER BY kcu.TABLE_NAME, kcu.COLUMN_NAME";
        
        try (PreparedStatement stmt = connection.prepareStatement(query)) {
            stmt.setString(1, database);
            ResultSet rs = stmt.executeQuery();
            
            int count = 0;
            while (rs.next()) {
                String childTable = rs.getString("child_table");
                String childFK = rs.getString("child_fk");
                String parentTable = rs.getString("parent_table");
                String parentPK = rs.getString("parent_pk");
                String constraintName = rs.getString("constraint_name");
                
               
                if (tables.contains(childTable) && tables.contains(parentTable)) {
                    Relationship rel = new Relationship();
                    rel.setParentTable(parentTable);
                    rel.setParentPrimaryKey(parentPK);
                    rel.setChildTable(childTable);
                    rel.setChildForeignKey(childFK);
                    rel.setRelationshipType("ONE_TO_MANY"); 
                    rel.setDetectionMethod("FOREIGN_KEY");
                    
                    String key = parentTable + "_" + childTable + "_" + childFK;
                    relationships.put(key, rel);
                    
                    logger.info("    Found: {} [{}] -> {} [{}] (constraint: {})", 
                        childTable, childFK, parentTable, parentPK, constraintName);
                    count++;
                }
            }
            
            logger.info(" Total relationships detected: {}", count);
            
            if (count == 0) {
                logger.warn("  NO RELATIONSHIPS DETECTED!");
                logger.warn("   This means:");
                logger.warn("   1. No foreign key constraints exist in the database");
                logger.warn("   2. Tables will be migrated as independent documents");
                logger.warn("   3. No embedding will occur");
                logger.warn("");
                logger.warn("   To fix this, add foreign keys:");
                logger.warn("   ALTER TABLE child_table ADD CONSTRAINT fk_name");
                logger.warn("   FOREIGN KEY (fk_column) REFERENCES parent_table(pk_column);");
            }
            
            return relationships;
            
        } catch (SQLException e) {
            logger.error(" Error detecting relationships: {}", e.getMessage());
            throw e;
        }
    }
    
    
    public boolean relationshipExists(
            Connection connection,
            String database,
            String parentTable,
            String childTable) throws SQLException {
        
        String query = 
            "SELECT COUNT(*) as count " +
            "FROM information_schema.KEY_COLUMN_USAGE kcu " +
            "WHERE kcu.TABLE_SCHEMA = ? " +
            "  AND kcu.TABLE_NAME = ? " +
            "  AND kcu.REFERENCED_TABLE_NAME = ?";
        
        try (PreparedStatement stmt = connection.prepareStatement(query)) {
            stmt.setString(1, database);
            stmt.setString(2, childTable);
            stmt.setString(3, parentTable);
            
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                return rs.getInt("count") > 0;
            }
        }
        
        return false;
    }
    
    
    public Set<String> getParentTables(Map<String, Relationship> relationships) {
        Set<String> parents = new HashSet<>();
        for (Relationship rel : relationships.values()) {
            parents.add(rel.getParentTable());
        }
        return parents;
    }
    
   
    public Set<String> getChildTables(Map<String, Relationship> relationships) {
        Set<String> children = new HashSet<>();
        for (Relationship rel : relationships.values()) {
            children.add(rel.getChildTable());
        }
        return children;
    }
    
    
    public List<Relationship> getChildrenForParent(
            Map<String, Relationship> relationships,
            String parentTable) {
        
        List<Relationship> children = new ArrayList<>();
        for (Relationship rel : relationships.values()) {
            if (rel.getParentTable().equals(parentTable)) {
                children.add(rel);
            }
        }
        return children;
    }
    
   
    public void printRelationshipReport(Map<String, Relationship> relationships) {
        logger.info("");
        logger.info("═══════════════════════════════════════════════════════");
        logger.info("            RELATIONSHIP DETECTION REPORT");
        logger.info("═══════════════════════════════════════════════════════");
        
        if (relationships.isEmpty()) {
            logger.info("");
            logger.info(" NO RELATIONSHIPS DETECTED");
            logger.info("");
            logger.info("All tables will be migrated as independent documents.");
            logger.info("No embedding will occur.");
            logger.info("");
            logger.info("To enable embedding, add foreign key constraints:");
            logger.info("  ALTER TABLE child_table");
            logger.info("  ADD CONSTRAINT fk_name");
            logger.info("  FOREIGN KEY (fk_column) REFERENCES parent_table(pk_column);");
            logger.info("");
        } else {
            logger.info("");
            logger.info("Total Relationships: {}", relationships.size());
            logger.info("");
            
           
            Map<String, List<Relationship>> byParent = new HashMap<>();
            for (Relationship rel : relationships.values()) {
                byParent.computeIfAbsent(rel.getParentTable(), k -> new ArrayList<>())
                        .add(rel);
            }
            
            for (Map.Entry<String, List<Relationship>> entry : byParent.entrySet()) {
                String parent = entry.getKey();
                List<Relationship> children = entry.getValue();
                
                logger.info(" Parent Table: {}", parent);
                logger.info("   Children ({}):", children.size());
                
                for (Relationship rel : children) {
                    logger.info("      ↳ {} [{}] (ONE_TO_MANY)", 
                        rel.getChildTable(), rel.getChildForeignKey());
                }
                logger.info("");
            }
        }
        
        logger.info("═══════════════════════════════════════════════════════");
        logger.info("");
    }
    
   
    public Map<String, Object> validateRelationship(
            Connection connection,
            Relationship relationship) throws SQLException {
        
        Map<String, Object> validation = new HashMap<>();
        
        String parentTable = relationship.getParentTable();
        String childTable = relationship.getChildTable();
        String parentPK = relationship.getParentPrimaryKey();
        String childFK = relationship.getChildForeignKey();
        
        
        String orphanQuery = 
            "SELECT COUNT(*) as orphan_count " +
            "FROM `" + childTable + "` c " +
            "LEFT JOIN `" + parentTable + "` p ON c.`" + childFK + "` = p.`" + parentPK + "` " +
            "WHERE p.`" + parentPK + "` IS NULL AND c.`" + childFK + "` IS NOT NULL";
        
        try (Statement stmt = connection.createStatement()) {
            ResultSet rs = stmt.executeQuery(orphanQuery);
            if (rs.next()) {
                long orphanCount = rs.getLong("orphan_count");
                validation.put("orphaned_records", orphanCount);
                validation.put("is_valid", orphanCount == 0);
                
                if (orphanCount > 0) {
                    logger.warn("  Found {} orphaned records in {} (no matching parent in {})", 
                        orphanCount, childTable, parentTable);
                }
            }
        }
        
        return validation;
    }
}
