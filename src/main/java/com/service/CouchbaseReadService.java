




package com.service;

import com.couchbase.client.java.Collection;
import com.couchbase.client.java.kv.GetResult;
import com.couchbase.client.java.json.JsonObject;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class CouchbaseReadService {

    @Autowired
    private CouchbaseConnectionService couchbaseConnectionService;

    @Autowired
    private EnterpriseEncryptionService encryptionService;

    
    public JsonObject readDecryptedDocument(
            String bucket,
            String scope,
            String collection,
            String documentId) {

        System.out.println("=== DECRYPTION DEBUG ===");
        System.out.println("Document ID: " + documentId);
        
        Collection cbCollection = couchbaseConnectionService
                .getCluster()
                .bucket(bucket)
                .scope(scope)
                .collection(collection);

        
        GetResult result = cbCollection.get(documentId);
        JsonObject encryptedDoc = result.contentAsObject();
        
        System.out.println("1. Retrieved document from Couchbase");
        System.out.println("   Total fields: " + encryptedDoc.getNames().size());
        
       
        encryptedDoc.getNames().forEach(field -> {
            Object value = encryptedDoc.get(field);
            System.out.println("   Field: " + field + 
                " | Type: " + (value != null ? value.getClass().getSimpleName() : "null") +
                " | Value preview: " + getValuePreview(value));
        });
        
        
        System.out.println("2. Attempting decryption...");
        JsonObject decryptedDoc = encryptionService.decryptDocument(encryptedDoc, documentId);
        
        System.out.println("3. After decryption:");
        System.out.println("   Total fields: " + decryptedDoc.getNames().size());
        
        
        System.out.println("4. Field comparison:");
        for (String field : encryptedDoc.getNames()) {
            Object encryptedValue = encryptedDoc.get(field);
            Object decryptedValue = decryptedDoc.get(field);
            
            boolean isEncrypted = encryptionService.isEncryptedValue(encryptedValue);
            boolean isSensitive = encryptionService.shouldEncryptField(field);
            
            System.out.println("   " + field + 
                " | Sensitive: " + isSensitive +
                " | Encrypted: " + isEncrypted +
                " | Changed: " + !String.valueOf(encryptedValue).equals(String.valueOf(decryptedValue)));
        }
        
        System.out.println("=== END DEBUG ===\n");
        
        return decryptedDoc;
    }
    
    private String getValuePreview(Object value) {
        if (value == null) return "null";
        if (!(value instanceof String)) return value.toString();
        
        String str = (String) value;
        if (str.length() <= 30) return str;
        
        
        if (str.matches("^[A-Za-z0-9+/=]+$") && str.length() > 40) {
            return str.substring(0, 30) + "... [Looks like Base64]";
        }
        
        return str.substring(0, 30) + "...";
    }
    
   
    public void testDocumentDecryption(String documentId) {
        try {
            System.out.println("\n TESTING DECRYPTION FOR: " + documentId);
            
            JsonObject decrypted = readDecryptedDocument(
                "your_bucket_name",  
                "_default",
                "_default", 
                documentId
            );
            
            
            String[] sensitiveFields = {"ssn", "email", "credit_card", "pan"};
            
            for (String field : sensitiveFields) {
                if (decrypted.containsKey(field)) {
                    Object value = decrypted.get(field);
                    System.out.println(" " + field + " = " + value);
                    
                    
                    if (value instanceof String) {
                        String str = (String) value;
                        if (str.length() > 50 && str.matches("^[A-Za-z0-9+/=]+$")) {
                            System.out.println("     WARNING: Still looks encrypted!");
                        }
                    }
                }
            }
            
        } catch (Exception e) {
            System.err.println("Test failed: " + e.getMessage());
            e.printStackTrace();
        }
    }
}