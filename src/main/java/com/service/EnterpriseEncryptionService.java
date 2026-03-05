package com.service;

import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.security.spec.KeySpec;
import java.util.*;

@Component
public class EnterpriseEncryptionService {
    
    private static final Logger logger = LoggerFactory.getLogger(EnterpriseEncryptionService.class);
    
   
    private static final String ALGORITHM = "AES";
    private static final String TRANSFORMATION = "AES/GCM/NoPadding";
    private static final String PBKDF2_ALGORITHM = "PBKDF2WithHmacSHA256";
    private static final int GCM_TAG_LENGTH = 128;
    private static final int GCM_IV_LENGTH = 12;
    private static final int PBKDF2_ITERATIONS = 100000;
    private static final int PBKDF2_KEY_LENGTH = 256;
    
    
    private static final byte[] STATIC_SALT = "EnterpriseEncryptionStaticSalt2024".getBytes(StandardCharsets.UTF_8);
    
    private final SecretKey secretKey;
    private final SecureRandom secureRandom;
    private final Set<String> pciKeywords;
    private final Set<String> hipaaKeywords;
    private final boolean pciEnabled;
    private final boolean hipaaEnabled;

    public EnterpriseEncryptionService(
            @Value("${encryption.password:#{null}}") String encryptionPassword,
            @Value("${security.pci.fields:}") String pciFields,
            @Value("${security.hipaa.fields:}") String hipaaFields,
            @Value("${security.compliance.pci.enabled:true}") boolean pciEnabled,
            @Value("${security.compliance.hipaa.enabled:true}") boolean hipaaEnabled) {

        this.secureRandom = new SecureRandom();
        this.secretKey = deriveKey(encryptionPassword);
        this.pciKeywords = parseKeywords(pciFields);
        this.hipaaKeywords = parseKeywords(hipaaFields);
        this.pciEnabled = pciEnabled;       
        this.hipaaEnabled = hipaaEnabled;

        logger.info("EncryptionService Initialized | PCI fields: {} | HIPAA fields: {}", 
                pciKeywords.size(), hipaaKeywords.size());
    }
    
  
    public boolean isPciEnabled() {
        return this.pciEnabled;
    }

    public boolean isHipaaEnabled() {
        return this.hipaaEnabled;
    }

    public Set<String> getPciKeywords() {
        return new HashSet<>(this.pciKeywords);
    }

    public Set<String> getHipaaKeywords() {
        return new HashSet<>(this.hipaaKeywords);
    }

   
    public JsonObject encryptDocument(JsonObject doc, String docId) {

        if (doc == null) return null;

        JsonObject result = JsonObject.create();

        for (String key : doc.getNames()) {

            Object value = doc.get(key);
            String normalizedKey = key.toLowerCase().trim();

            
            if (value instanceof JsonObject) {

                JsonObject encryptedChild =
                        encryptDocument((JsonObject) value, docId + "." + key);

                result.put(key, encryptedChild);
            }

           
            else if (value instanceof JsonArray) {

                JsonArray encryptedArray = encryptArray(
                        (JsonArray) value,
                        normalizedKey,
                        docId + "." + key
                );

                result.put(key, encryptedArray);
            }

           
            else if (value != null && shouldEncryptField(normalizedKey)) {

                result.put(key, encrypt(String.valueOf(value)));
            }

            
            else {
                result.put(key, value);
            }
        }

        return result;
    }

    
    private JsonArray encryptArray(JsonArray array, String parentField, String path) {

        JsonArray result = JsonArray.create();

        for (int i = 0; i < array.size(); i++) {

            Object item = array.get(i);

            
            if (item instanceof JsonObject) {
                result.add(
                    encryptDocument((JsonObject) item, path + "[" + i + "]")
                );
            }

           
            else if (item != null && shouldEncryptField(parentField)) {
                result.add(encrypt(String.valueOf(item)));
            }

            
            else {
                result.add(item);
            }
        }

        return result;
    }



    
    public Map<String, Object> encryptMySQLRow(Map<String, Object> row, String tableName) {
        if (row == null || row.isEmpty()) return row;
        
        Map<String, Object> result = new HashMap<>();
        
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String columnName = entry.getKey();
            Object value = entry.getValue();
            
            if (value == null) {
                result.put(columnName, null);
                continue;
            }
            
            String fieldName = columnName.toLowerCase();
            

            
            if (shouldEncryptField(fieldName) && value != null) {

                String stringValue = String.valueOf(value); 

                if (!stringValue.isEmpty()) {
                    result.put(columnName, encrypt(stringValue));
                } else {
                    result.put(columnName, value);
                }

            } else {
                result.put(columnName, value);
            }

        }
        
        return result;
    }

   
    public JsonObject decryptDocument(JsonObject doc, String docId) {
        if (doc == null) return doc;
        
        JsonObject result = JsonObject.create();
        
        for (String key : doc.getNames()) {
            Object value = doc.get(key);
            
            if (value instanceof JsonObject) {
               
                result.put(key, decryptDocument((JsonObject) value, docId + "." + key));
            } else if (value instanceof JsonArray) {
              
                JsonArray array = (JsonArray) value;
                JsonArray decryptedArray = JsonArray.create();
                
                for (int i = 0; i < array.size(); i++) {
                    Object item = array.get(i);
                    
                    if (item instanceof JsonObject) {
                        decryptedArray.add(decryptDocument((JsonObject) item, docId + "." + key + "[" + i + "]"));
                    } else if (item instanceof String) {
                        try {
                            decryptedArray.add(decrypt((String) item));
                        } catch (Exception e) {
                            decryptedArray.add(item);
                        }
                    } else {
                        decryptedArray.add(item);
                    }
                }
                result.put(key, decryptedArray);
            } else if (value instanceof String) {
                String strValue = (String) value;
                try {
                   
                    result.put(key, decrypt(strValue));
                } catch (Exception e) {
                   
                    result.put(key, value);
                }
            } else {
                result.put(key, value);
            }
        }
        
        return result;
    }

    
    public Map<String, Object> decryptMySQLRow(Map<String, Object> row, String tableName) {
        if (row == null || row.isEmpty()) return row;
        
        Map<String, Object> result = new HashMap<>();
        
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String columnName = entry.getKey();
            Object value = entry.getValue();
            
            if (value instanceof String) {
                String strValue = (String) value;
                try {
                    
                    result.put(columnName, decrypt(strValue));
                } catch (Exception e) {
                   
                    result.put(columnName, value);
                }
            } else {
                result.put(columnName, value);
            }
        }
        
        return result;
    }

   
    public boolean shouldEncryptField(String fieldName) {

        if (fieldName == null) {
            return false;
        }

        String normalized = fieldName.toLowerCase().trim();

        
        if (pciEnabled && pciKeywords.contains(normalized)) {
            return true;
        }

        if (hipaaEnabled && hipaaKeywords.contains(normalized)) {
            return true;
        }

        return false;
    }


    
    public String encrypt(String plaintext) {
        if (plaintext == null || plaintext.isEmpty()) return plaintext;
        
        try {
            byte[] iv = new byte[GCM_IV_LENGTH];
            secureRandom.nextBytes(iv);
            
            Cipher cipher = Cipher.getInstance(TRANSFORMATION);
            cipher.init(Cipher.ENCRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH, iv));
            
            byte[] ciphertext = cipher.doFinal(plaintext.getBytes(StandardCharsets.UTF_8));
            ByteBuffer buffer = ByteBuffer.allocate(iv.length + ciphertext.length);
            buffer.put(iv).put(ciphertext);
            
            return Base64.getEncoder().encodeToString(buffer.array());
        } catch (Exception e) {
            logger.error("Encryption failed", e);
            return plaintext;
        }
    }
    
 
    public boolean isEncryptedValue(Object value) {
        if (!(value instanceof String str)) {
            return false;
        }

        try {
            byte[] decoded = Base64.getDecoder().decode(str);
            return decoded.length > GCM_IV_LENGTH; // IV + ciphertext
        } catch (Exception e) {
            return false;
        }
    }

    
  
    public String decrypt(String encryptedData) {
        if (encryptedData == null || encryptedData.isEmpty()) {
            return encryptedData;
        }
        
        try {
            byte[] decoded = Base64.getDecoder().decode(encryptedData);
            ByteBuffer buffer = ByteBuffer.wrap(decoded);
            
            
            if (decoded.length <= GCM_IV_LENGTH) {
                logger.debug("Data too short for encryption, returning original");
                return encryptedData;
            }
            
            byte[] iv = new byte[GCM_IV_LENGTH];
            buffer.get(iv);
            byte[] ciphertext = new byte[buffer.remaining()];
            buffer.get(ciphertext);
            
            Cipher cipher = Cipher.getInstance(TRANSFORMATION);
            cipher.init(Cipher.DECRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH, iv));
            byte[] plaintext = cipher.doFinal(ciphertext);
            
            return new String(plaintext, StandardCharsets.UTF_8);
            
        } catch (IllegalArgumentException e) {
           
            logger.debug("Data is not Base64 (likely plaintext): {}...", 
                        encryptedData.substring(0, Math.min(20, encryptedData.length())));
            return encryptedData;
            
        } catch (Exception e) {
           
            return encryptedData;
        }
    }

   
    public void debugEncryptionIssue(String fieldName, String value, String tableName) {
        logger.info(" DEBUG ENCRYPTION TEST");
        logger.info("   Field: {}", fieldName);
        logger.info("   Value length: {}", value != null ? value.length() : 0);
        logger.info("   Should encrypt: {}", shouldEncryptField(fieldName.toLowerCase()));
        
        if (value != null && !value.isEmpty() && shouldEncryptField(fieldName.toLowerCase())) {
            try {
                String encrypted = encrypt(value);
                logger.info("    Encryption SUCCESS");
                logger.info("   Original: {}... ({} chars)", 
                           value.substring(0, Math.min(50, value.length())), value.length());
                logger.info("   Encrypted: {}... ({} chars)", 
                           encrypted.substring(0, Math.min(50, encrypted.length())), encrypted.length());
            } catch (Exception e) {
                logger.error("    Encryption FAILED: {}", e.getMessage());
            }
        }
    }
    
    
    public boolean wasFieldEncrypted(String fieldName) {
        if (fieldName == null) return false;
        
        String normalized = fieldName.toLowerCase().trim();
        
        
        return pciKeywords.contains(normalized) || hipaaKeywords.contains(normalized);
    }

    public String decryptForMigration(String fieldName, String value) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        
        
        String normalized = fieldName.toLowerCase().trim();
        boolean isPciField = pciKeywords.contains(normalized);
        boolean isHipaaField = hipaaKeywords.contains(normalized);
        
        if (!isPciField && !isHipaaField) {
            return value; 
        }
        
        try {
           
            return decrypt(value);
        } catch (Exception e) {
            
            return value;
        }
    }

   
    public JsonObject decryptForMigration(JsonObject doc, String docId) {
        if (doc == null) return doc;
        
        JsonObject result = JsonObject.create();
        
        for (String key : doc.getNames()) {
            Object value = doc.get(key);
            String normalizedKey = key.toLowerCase().trim();
            
            
            boolean wasInConfig = pciKeywords.contains(normalizedKey) || 
                                  hipaaKeywords.contains(normalizedKey);
            
            if (wasInConfig && value instanceof String) {
                try {
                    result.put(key, decrypt((String) value));
                } catch (Exception e) {
                    logger.warn("Migration: Could not decrypt field {}, keeping as-is", key);
                    result.put(key, value);
                }
            } 
            else if (value instanceof JsonObject) {
                result.put(key, decryptForMigration((JsonObject) value, docId + "." + key));
            }
            else if (value instanceof JsonArray) {
                JsonArray array = (JsonArray) value;
                JsonArray decryptedArray = JsonArray.create();
                
                for (int i = 0; i < array.size(); i++) {
                    Object item = array.get(i);
                    if (item instanceof JsonObject) {
                        decryptedArray.add(decryptForMigration((JsonObject) item, docId + "." + key + "[" + i + "]"));
                    } else if (item instanceof String && wasInConfig) {
                        try {
                            decryptedArray.add(decrypt((String) item));
                        } catch (Exception e) {
                            decryptedArray.add(item);
                        }
                    } else {
                        decryptedArray.add(item);
                    }
                }
                result.put(key, decryptedArray);
            }
            else {
                result.put(key, value);
            }
        }
        
        return result;
    }

    
    public Map<String, Object> decryptForMigration(Map<String, Object> row, String tableName) {
        if (row == null || row.isEmpty()) return row;
        
        Map<String, Object> result = new HashMap<>();
        
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String columnName = entry.getKey();
            Object value = entry.getValue();
            String normalizedKey = columnName.toLowerCase().trim();
            
            
            boolean wasInConfig = pciKeywords.contains(normalizedKey) || 
                                  hipaaKeywords.contains(normalizedKey);
            
            if (wasInConfig && value instanceof String) {
                try {
                    result.put(columnName, decrypt((String) value));
                } catch (Exception e) {
                    logger.warn("Migration: Could not decrypt column {} in table {}", 
                              columnName, tableName);
                    result.put(columnName, value);
                }
            } else {
                result.put(columnName, value);
            }
        }
        
        return result;
    }

   
    
    private SecretKey deriveKey(String password) {
        try {
            if (password == null || password.trim().isEmpty()) {
               
                byte[] keyBytes = new byte[32]; 
                secureRandom.nextBytes(keyBytes);
                return new SecretKeySpec(keyBytes, ALGORITHM);
            }
            
           
            KeySpec spec = new PBEKeySpec(password.toCharArray(), STATIC_SALT, PBKDF2_ITERATIONS, PBKDF2_KEY_LENGTH);
            SecretKeyFactory factory = SecretKeyFactory.getInstance(PBKDF2_ALGORITHM);
            return new SecretKeySpec(factory.generateSecret(spec).getEncoded(), ALGORITHM);
        } catch (Exception e) {
            throw new RuntimeException("Encryption initialization failed", e);
        }
    }
    
    private Set<String> parseKeywords(String fields) {
        return fields == null || fields.trim().isEmpty() ? new HashSet<>() :
            Arrays.stream(fields.split(","))
                .map(String::trim)
                .map(String::toLowerCase)
                .collect(HashSet::new, HashSet::add, HashSet::addAll);
    }
}