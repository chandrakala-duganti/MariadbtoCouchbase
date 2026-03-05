package com.model;


public class Relationship {
    
    private String parentTable;
    private String parentPrimaryKey;
    private String childTable;
    private String childForeignKey;
    private String relationshipType; 
    private String detectionMethod; 
    private String junctionTable; 
    
    
    public Relationship() {
    }
    
    public Relationship(String parentTable, String parentPrimaryKey, 
                       String childTable, String childForeignKey, 
                       String relationshipType) {
        this.parentTable = parentTable;
        this.parentPrimaryKey = parentPrimaryKey;
        this.childTable = childTable;
        this.childForeignKey = childForeignKey;
        this.relationshipType = relationshipType;
    }
    
   
    public String getParentTable() {
        return parentTable;
    }
    
    public void setParentTable(String parentTable) {
        this.parentTable = parentTable;
    }
    
    public String getParentPrimaryKey() {
        return parentPrimaryKey;
    }
    
    public void setParentPrimaryKey(String parentPrimaryKey) {
        this.parentPrimaryKey = parentPrimaryKey;
    }
    
    public String getChildTable() {
        return childTable;
    }
    
    public void setChildTable(String childTable) {
        this.childTable = childTable;
    }
    
    public String getChildForeignKey() {
        return childForeignKey;
    }
    
    public void setChildForeignKey(String childForeignKey) {
        this.childForeignKey = childForeignKey;
    }
    
    public String getRelationshipType() {
        return relationshipType;
    }
    
    public void setRelationshipType(String relationshipType) {
        this.relationshipType = relationshipType;
    }
    
    public String getDetectionMethod() {
        return detectionMethod;
    }
    
    public void setDetectionMethod(String detectionMethod) {
        this.detectionMethod = detectionMethod;
    }
    
   
    public String getJunctionTable() {
        return junctionTable;
    }
    
    public void setJunctionTable(String junctionTable) {
        this.junctionTable = junctionTable;
    }
    
   
    @Override
    public String toString() {
        return String.format("Relationship{parent=%s.%s -> child=%s.%s, type=%s, junction=%s}", 
            parentTable, parentPrimaryKey, childTable, childForeignKey, relationshipType, junctionTable);
    }
    
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        
        Relationship that = (Relationship) obj;
        return parentTable.equals(that.parentTable) &&
               childTable.equals(that.childTable) &&
               parentPrimaryKey.equals(that.parentPrimaryKey) &&
               childForeignKey.equals(that.childForeignKey);
    }
    
    @Override
    public int hashCode() {
        int result = parentTable.hashCode();
        result = 31 * result + childTable.hashCode();
        result = 31 * result + parentPrimaryKey.hashCode();
        result = 31 * result + childForeignKey.hashCode();
        return result;
    }
}