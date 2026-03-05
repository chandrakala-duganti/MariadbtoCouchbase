package com.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

public class JsonDiffUtil {
    
    private static final Logger logger = LoggerFactory.getLogger(JsonDiffUtil.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static Map<String, Object> detectEmbeddedChanges(
            String oldJsonStr, String newJsonStr, String itemIdField) {
        
        Map<String, Object> changes = new LinkedHashMap<>();
        
        if ((oldJsonStr == null || oldJsonStr.trim().isEmpty() || oldJsonStr.equals("null")) &&
            (newJsonStr == null || newJsonStr.trim().isEmpty() || newJsonStr.equals("null"))) {
            return changes;
        }
        
        try {
            JsonNode oldJson = parseJsonSafely(oldJsonStr);
            JsonNode newJson = parseJsonSafely(newJsonStr);
            
            if (!oldJson.isArray() || !newJson.isArray()) {
                logger.warn(" Not arrays. Old: {}, New: {}", 
                    oldJson.getNodeType(), newJson.getNodeType());
                changes.put("_fullReplacement", newJsonStr);
                return changes;
            }
            
            ArrayNode oldArray = (ArrayNode) oldJson;
            ArrayNode newArray = (ArrayNode) newJson;
            
            logger.debug(" Comparing: OLD={}, NEW={}, ID={}", 
                oldArray.size(), newArray.size(), itemIdField);
            
            Map<String, JsonNode> oldItemsMap = buildItemMap(oldArray, itemIdField);
            Map<String, JsonNode> newItemsMap = buildItemMap(newArray, itemIdField);
            
           
            for (Map.Entry<String, JsonNode> entry : newItemsMap.entrySet()) {
                String itemId = entry.getKey();
                JsonNode newItem = entry.getValue();
                
                if (oldItemsMap.containsKey(itemId)) {
                    JsonNode oldItem = oldItemsMap.get(itemId);
                    Map<String, Object> itemChanges = compareJsonObjects(oldItem, newItem);
                    
                    if (!itemChanges.isEmpty()) {
                        changes.put("UPDATE:" + itemId, itemChanges);
                        logger.debug(" UPDATE {}: {} fields", itemId, itemChanges.size());
                    }
                } else {
                    changes.put("INSERT:" + itemId, objectMapper.convertValue(newItem, Map.class));
                    logger.debug("INSERT {}", itemId);
                }
            }
            
            
            for (String itemId : oldItemsMap.keySet()) {
                if (!newItemsMap.containsKey(itemId)) {
                    changes.put("DELETE:" + itemId, itemId);
                    logger.debug(" DELETE {}", itemId);
                }
            }
            
            logger.info(" Detected {} changes", changes.size());
            
        } catch (Exception e) {
            logger.error(" Error detecting changes: {}", e.getMessage(), e);
            changes.put("_error", e.getMessage());
        }
        
        return changes;
    }

    private static JsonNode parseJsonSafely(String jsonStr) {
        if (jsonStr == null || jsonStr.trim().isEmpty() || 
            jsonStr.equals("null") || jsonStr.equals("[]")) {
            return objectMapper.createArrayNode();
        }
        
        try {
            return objectMapper.readTree(jsonStr);
        } catch (Exception e) {
            logger.warn(" Parse failed, returning empty array");
            return objectMapper.createArrayNode();
        }
    }

    private static Map<String, JsonNode> buildItemMap(ArrayNode array, String idField) {
        Map<String, JsonNode> itemMap = new LinkedHashMap<>();
        
        for (JsonNode item : array) {
            if (!item.isObject()) {
                continue;
            }
            
            if (item.has(idField)) {
                String itemId = item.get(idField).asText();
                itemMap.put(itemId, item);
            } else {
                Iterator<String> fieldNames = item.fieldNames();
                if (fieldNames.hasNext()) {
                    String firstField = fieldNames.next();
                    String fallbackId = item.get(firstField).asText();
                    itemMap.put(fallbackId, item);
                }
            }
        }
        
        return itemMap;
    }

    private static Map<String, Object> compareJsonObjects(JsonNode oldObj, JsonNode newObj) {
        Map<String, Object> changes = new LinkedHashMap<>();
        
        Iterator<Map.Entry<String, JsonNode>> fields = newObj.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String fieldName = field.getKey();
            JsonNode newValue = field.getValue();
            JsonNode oldValue = oldObj.get(fieldName);
            
            if (oldValue == null || !oldValue.equals(newValue)) {
                changes.put(fieldName, convertJsonNodeToObject(newValue));
            }
        }
        
        return changes;
    }

    private static Object convertJsonNodeToObject(JsonNode node) {
        if (node == null || node.isNull()) return null;
        if (node.isBoolean()) return node.asBoolean();
        if (node.isInt()) return node.asInt();
        if (node.isLong()) return node.asLong();
        if (node.isDouble() || node.isFloat()) return node.asDouble();
        if (node.isTextual()) return node.asText();
        if (node.isArray() || node.isObject()) return node.toString();
        return node.asText();
    }
}