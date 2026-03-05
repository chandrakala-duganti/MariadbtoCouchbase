






package com.service;

import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.BitSet;

@Component
public class MariadbToCouchbaseTypeMapper {

    private static final Logger logger = LoggerFactory.getLogger(MariadbToCouchbaseTypeMapper.class);

    
    private static final DateTimeFormatter ISO_DATE_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE;
    private static final DateTimeFormatter ISO_TIME_FORMATTER = DateTimeFormatter.ISO_LOCAL_TIME;
    private static final DateTimeFormatter ISO_DATETIME_FORMATTER = DateTimeFormatter.ISO_LOCAL_DATE_TIME;

    
    
    public static Object convertToCouchbaseType(Object value, int jdbcType, String columnName) {
        if (value == null) {
            return null;
        }

        try {
            
            if (jdbcType == Types.OTHER && value instanceof byte[]) {
                return convertJsonColumnValue(value);
            }
            
            
            if (value instanceof byte[]) {
                if (jdbcType == Types.VARCHAR || jdbcType == Types.LONGVARCHAR || 
                    jdbcType == Types.CHAR || jdbcType == Types.CLOB) {
                    try {
                        String textValue = new String((byte[]) value, java.nio.charset.StandardCharsets.UTF_8);
                        logger.debug("Converted byte[] to String for TEXT/VARCHAR column: {}", columnName);
                        return textValue;
                    } catch (Exception e) {
                        logger.warn("Failed to convert byte[] to string for column {}: {}", columnName, e.getMessage());
                        return bytesToHex((byte[]) value);
                    }
                }
            }
            
            
            if (value instanceof String) {
                String stringValue = (String) value;
                if (isJsonContent(stringValue)) {
                    try {
                        return convertJsonColumnValue(value);
                    } catch (Exception e) {
                        logger.debug("JSON parsing failed for column {}, using text", columnName);
                    }
                }
            }

           
            switch (jdbcType) {
                case Types.BIT:
                case Types.BOOLEAN:
                    return convertBitValue(value);

                case Types.TINYINT:
                case Types.SMALLINT:
                case Types.INTEGER:
                    return convertIntegerValue(value);

                case Types.BIGINT:
                    return convertBigIntValue(value);

                case Types.FLOAT:
                case Types.REAL:
                    return convertFloatValue(value);

                case Types.DOUBLE:
                    return convertDoubleValue(value);

                case Types.DECIMAL:
                case Types.NUMERIC:
                    return convertDecimalValue(value);

                case Types.CHAR:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.CLOB:
                    return convertTextColumnValue(value);

                case Types.BINARY:
                case Types.VARBINARY:
                case Types.LONGVARBINARY:
                case Types.BLOB:
                    return convertBinaryValue(value);

                case Types.DATE:
                    if (isYearColumn(columnName)) {
                        return convertYearValue(value);
                    }
                    return convertDateValue(value);

                case Types.TIME:
                    return convertTimeValue(value);

                case Types.TIMESTAMP:
                    if (isYearColumn(columnName)) {
                        return convertYearValue(value);
                    }
                    return convertTimestampValue(value);

                case Types.OTHER:
                    if (isYearColumn(columnName)) {
                        return convertYearValue(value);
                    }
                    return convertJsonColumnValue(value);

                default:
                    return safeToString(value);
            }
        } catch (Exception e) {
            logger.warn("Conversion error for JDBC type {} with column {}: {}", jdbcType, columnName, e.getMessage());
            return safeToString(value);
        }
    }

   
    private static Object convertFloatValue(Object value) {
        if (value == null) return null;
        
        try {
           
            String stringValue = value.toString();
            return new BigDecimal(stringValue);
        } catch (Exception e) {
            logger.warn("Float conversion error: {}", e.getMessage());
            return safeToString(value);
        }
    }

    private static Object convertDoubleValue(Object value) {
        return convertFloatValue(value);
    }

   
    private static Object convertDecimalValue(Object value) {
        if (value == null) return null;
        
        try {
            if (value instanceof BigDecimal) {
               
                return value;
            } else if (value instanceof String) {
                
                return new BigDecimal((String) value);
            } else if (value instanceof Number) {
              
                if (value instanceof Double || value instanceof Float) {
                    
                    return new BigDecimal(value.toString());
                }
                return new BigDecimal(value.toString());
            } else {
                return new BigDecimal(value.toString());
            }
        } catch (Exception e) {
            logger.warn("Decimal conversion error: {}", e.getMessage());
            return safeToString(value);
        }
    }

    
    private static Object convertJsonValue(Object value) {
        if (value instanceof String) {
            String jsonString = (String) value;
            try {
                return JsonObject.fromJson(jsonString);
            } catch (Exception e1) {
                try {
                    return JsonArray.fromJson(jsonString);
                } catch (Exception e2) {
                    return jsonString;
                }
            }
        }
        return value;
    }

    
    private static Object convertStringValueWithJsonDetection(Object value) {
        if (!(value instanceof String)) {
            return safeToString(value);
        }
        
        String stringValue = ((String) value).trim();
        if (stringValue.isEmpty()) {
            return stringValue;
        }
        
        char firstChar = stringValue.charAt(0);
        char lastChar = stringValue.charAt(stringValue.length() - 1);
        
        if ((firstChar == '{' && lastChar == '}') || (firstChar == '[' && lastChar == ']')) {
            try {
                if (firstChar == '{') {
                    return JsonObject.fromJson(stringValue);
                } else {
                    return JsonArray.fromJson(stringValue);
                }
            } catch (Exception e) {
                return stringValue;
            }
        }
        
        return stringValue;
    }
    
    
    private static Object convertJsonColumnValue(Object value) {
        if (value == null) return null;
        
        try {
            String jsonString = null;
            
           
            if (value instanceof byte[]) {
                jsonString = new String((byte[]) value, java.nio.charset.StandardCharsets.UTF_8);
                logger.debug("Converted byte[] to JSON string for parsing");
            } else if (value instanceof String) {
                jsonString = (String) value;
            } else {
                return value;
            }
            
           
            jsonString = jsonString.trim();
            
            if (jsonString.isEmpty()) {
                return jsonString;
            }
            
            char firstChar = jsonString.charAt(0);
            char lastChar = jsonString.charAt(jsonString.length() - 1);
            
            if (firstChar == '{' && lastChar == '}') {
                JsonObject jsonObj = JsonObject.fromJson(jsonString);
                logger.debug("Successfully parsed JSON object");
                return jsonObj;
            } else if (firstChar == '[' && lastChar == ']') {
                JsonArray jsonArr = JsonArray.fromJson(jsonString);
                logger.debug("Successfully parsed JSON array");
                return jsonArr;
            } else {
                
                logger.debug("Not valid JSON structure, returning as string");
                return jsonString;
            }
        } catch (Exception e) {
            logger.warn("JSON column conversion error: {}", e.getMessage());
           
            if (value instanceof byte[]) {
                logger.warn("Falling back to hex conversion for byte[]");
                return bytesToHex((byte[]) value);
            }
            return safeToString(value);
        }
    }
    
   
//    private static Object convertTextColumnValue(Object value) {
//        if (value == null) return null;
//        
//        try {
//            if (value instanceof String) {
//                String textValue = (String) value;
//                
//                
//                textValue = textValue.replace("\n", " ").replace("\r", "");
//                
//              
//                if (isJsonContent(textValue)) {
//                    try {
//                        return convertJsonColumnValue(textValue);
//                    } catch (Exception e) {
//                       
//                        return textValue;
//                    }
//                }
//                
//               
//                return textValue;
//            }
//            return safeToString(value);
//        } catch (Exception e) {
//            logger.warn("Text column conversion error: {}", e.getMessage());
//            return safeToString(value);
//        }
//    }
    
    
    private static Object convertTextColumnValue(Object value) {
        if (value == null) return null;
        
        String textValue = null;
        
        // Handle java.sql.Clob (including MariaDbClob)
        if (value instanceof java.sql.Clob) {
            try {
                java.sql.Clob clob = (java.sql.Clob) value;
                textValue = clob.getSubString(1, (int) clob.length());
                logger.debug("Converted Clob to String ({} chars)", textValue.length());
            } catch (Exception e) {
                logger.warn("Failed to convert Clob to String: {}", e.getMessage());
                return null;
            }
        } else if (value instanceof String) {
            textValue = (String) value;
        } else {
            return safeToString(value);
        }
        
        if (textValue == null) return null;
        
        // Clean up newlines
        textValue = textValue.replace("\n", " ").replace("\r", "");
        
        // Try to detect JSON
        if (isJsonContent(textValue)) {
            try {
                return convertJsonColumnValue(textValue);
            } catch (Exception e) {
                // Not valid JSON, return as text
                return textValue;
            }
        }
        
        return textValue;
    }

   
    private static Object convertYearValue(Object value) {
        if (value == null) return null;
        
        try {
            if (value instanceof java.sql.Date) {
                int year = ((java.sql.Date) value).toLocalDate().getYear();
                return String.valueOf(year);
            } else if (value instanceof Number) {
                int year = ((Number) value).intValue();
                return String.valueOf(year);
            } else if (value instanceof String) {
                String yearStr = (String) value;
                if (yearStr.contains("-")) {
                    try {
                        String[] parts = yearStr.split("-");
                        if (parts.length > 0) {
                            return parts[0];
                        }
                    } catch (Exception e) {
                        if (yearStr.length() >= 4) {
                            return yearStr.substring(0, 4);
                        }
                        return yearStr;
                    }
                }
                return yearStr;
            } else {
                return String.valueOf(value);
            }
        } catch (Exception e) {
            logger.warn("Year conversion error: {}", e.getMessage());
            return safeToString(value);
        }
    }

  
    private static Object convertTimestampValue(Object value) {
        if (value == null) return null;
        
        try {
            if (value instanceof java.sql.Timestamp) {
                return convertToISODateTime((java.sql.Timestamp) value);
            } else if (value instanceof java.sql.Date) {
                return convertToISODate((java.sql.Date) value);
            } else if (value instanceof java.util.Date) {
                return convertToISODateTime((java.util.Date) value);
            } else if (value instanceof String) {
                String strValue = (String) value;
                return convertStringToISOFormat(strValue);
            } else {
                return safeToString(value);
            }
        } catch (Exception e) {
            logger.warn("Timestamp conversion error: {}", e.getMessage());
            return safeToString(value);
        }
    }

    private static Object convertDateValue(Object value) {
        if (value == null) return null;
        
        try {
            if (value instanceof java.sql.Date) {
                return convertToISODate((java.sql.Date) value);
            } else if (value instanceof java.sql.Timestamp) {
                return convertToISODate((java.sql.Timestamp) value);
            } else if (value instanceof String) {
                String dateStr = (String) value;
                return convertStringToISOFormat(dateStr);
            } else {
                return safeToString(value);
            }
        } catch (Exception e) {
            logger.warn("Date conversion error: {}", e.getMessage());
            return safeToString(value);
        }
    }

    private static Object convertTimeValue(Object value) {
        if (value == null) return null;
        
        try {
            if (value instanceof java.sql.Time) {
                return convertToISOTime((java.sql.Time) value);
            } else if (value instanceof String) {
                String timeStr = (String) value;
                if (timeStr == null || timeStr.trim().isEmpty()) return null;
                return timeStr;
            } else {
                return safeToString(value);
            }
        } catch (Exception e) {
            logger.warn("Time conversion error: {}", e.getMessage());
            return safeToString(value);
        }
    }

    
    private static String convertToISODateTime(java.sql.Timestamp timestamp) {
        LocalDateTime localDateTime = timestamp.toLocalDateTime();
        return localDateTime.format(ISO_DATETIME_FORMATTER);
    }

    private static String convertToISODateTime(java.util.Date date) {
        LocalDateTime localDateTime = date.toInstant()
            .atZone(ZoneId.systemDefault())
            .toLocalDateTime();
        return localDateTime.format(ISO_DATETIME_FORMATTER);
    }

    private static String convertToISODate(java.sql.Date date) {
        LocalDate localDate = date.toLocalDate();
        return localDate.format(ISO_DATE_FORMATTER);
    }

    private static String convertToISODate(java.sql.Timestamp timestamp) {
        LocalDate localDate = timestamp.toLocalDateTime().toLocalDate();
        return localDate.format(ISO_DATE_FORMATTER);
    }

    private static String convertToISOTime(java.sql.Time time) {
        LocalTime localTime = time.toLocalTime();
        return localTime.format(ISO_TIME_FORMATTER);
    }

    private static String convertStringToISOFormat(String dateTimeStr) {
        if (dateTimeStr == null) return null;
        
        String cleaned = dateTimeStr.trim();
        if (cleaned.isEmpty()) return null;

        if (cleaned.contains("T")) {
            return cleaned;
        }

        if (cleaned.contains(" ")) {
            try {
                LocalDateTime dateTime = LocalDateTime.parse(cleaned, 
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                return dateTime.format(ISO_DATETIME_FORMATTER);
            } catch (DateTimeParseException e) {
                return cleaned;
            }
        }
        
        return cleaned;
    }

    
    private static Object convertBitValue(Object value) {
        if (value instanceof Boolean) {
            return value;
        } else if (value instanceof java.util.BitSet) {
            java.util.BitSet bitSet = (java.util.BitSet) value;
            return bitSetToHexString(bitSet);
        } else if (value instanceof byte[]) {
            byte[] bytes = (byte[]) value;
            return bytes.length == 1 ? bytes[0] != 0 : new BigInteger(1, bytes).longValue();
        } else if (value instanceof Number) {
            return ((Number) value).longValue() != 0;
        } else {
            return Boolean.parseBoolean(value.toString());
        }
    }

    private static Object convertBigIntValue(Object value) {
        if (value instanceof BigInteger) {
            BigInteger bigInt = (BigInteger) value;
            return isWithinLongRange(bigInt) ? bigInt.longValue() : bigInt.toString();
        }
        return value;
    }

    private static Object convertIntegerValue(Object value) {
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        return value;
    }

    
//    private static Object convertBinaryValue(Object value) {
//        if (value instanceof byte[]) {
//           
//            try {
//                String stringValue = new String((byte[]) value, java.nio.charset.StandardCharsets.UTF_8);
//                if (isJsonContent(stringValue)) {
//                    return convertJsonColumnValue(value);
//                }
//            } catch (Exception e) {
//               
//            }
//            
//          
//            return bytesToHex((byte[]) value);
//        }
//        return value;
//    }
    
    
    private static Object convertBinaryValue(Object value) {
        if (value == null) return null;
        
        byte[] bytes = null;
        
        // Handle java.sql.Blob (including MariaDbBlob)
        if (value instanceof java.sql.Blob) {
            try {
                java.sql.Blob blob = (java.sql.Blob) value;
                bytes = blob.getBytes(1, (int) blob.length());
                logger.debug("Converted Blob to byte[] ({} bytes)", bytes.length);
            } catch (Exception e) {
                logger.warn("Failed to convert Blob to byte[]: {}", e.getMessage());
                return null;
            }
        } else if (value instanceof byte[]) {
            bytes = (byte[]) value;
        } else {
            logger.warn("Unexpected binary value type: {}", value.getClass().getName());
            return safeToString(value);
        }
        
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        
        // Try to detect if it's JSON
        try {
            String stringValue = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
            if (isJsonContent(stringValue)) {
                return convertJsonColumnValue(stringValue);
            }
        } catch (Exception e) {
            // Not JSON, continue to hex conversion
        }
        
        // Convert to hex string
        return bytesToHex(bytes);
    }
    public static String bytesToHex(byte[] bytes) {
        if (bytes == null) return null;
        
        StringBuilder hexString = new StringBuilder();
        for (byte b : bytes) {
            String hex = Integer.toHexString(0xff & b);
            if (hex.length() == 1) {
                hexString.append('0');
            }
            hexString.append(hex);
        }
        return "0x" + hexString.toString().toUpperCase();
    }

    
    private static String bitSetToHexString(java.util.BitSet bitSet) {
        if (bitSet == null || bitSet.isEmpty()) {
            return "0x0";
        }
        
       
        byte[] bytes = bitSet.toByteArray();
        
       
        return bytesToHex(bytes);
    }

   
    private static boolean isYearColumn(String columnName) {
        if (columnName == null) return false;
        String lowerColumn = columnName.toLowerCase();
        return lowerColumn.contains("year");
    }
    
    
    private static boolean isJsonContent(String value) {
        if (value == null || value.trim().isEmpty()) {
            return false;
        }
        
        String trimmed = value.trim();
        if (trimmed.length() < 2) {
            return false;
        }
        
        char firstChar = trimmed.charAt(0);
        char lastChar = trimmed.charAt(trimmed.length() - 1);
        
       
        boolean hasJsonStructure = (firstChar == '{' && lastChar == '}') || 
                                  (firstChar == '[' && lastChar == ']');
        
        if (!hasJsonStructure) {
            return false;
        }
        
        
        try {
            if (firstChar == '{') {
                JsonObject.fromJson(trimmed);
                return true;
            } else {
                JsonArray.fromJson(trimmed);
                return true;
            }
        } catch (Exception e) {
            return false;
        }
    }
    
   
    private static int countOccurrences(String str, char ch) {
        int count = 0;
        for (int i = 0; i < str.length(); i++) {
            if (str.charAt(i) == ch) {
                count++;
            }
        }
        return count;
    }

    private static String safeToString(Object value) {
        return value != null ? value.toString() : null;
    }

    private static boolean isWithinLongRange(BigInteger bigInt) {
        return bigInt.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) <= 0 && 
               bigInt.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) >= 0;
    }

   
    public static MySQLDataType detectDataType(int jdbcType, String typeName) {
        if (typeName != null) {
            String normalizedTypeName = typeName.toUpperCase();
            try {
                return MySQLDataType.valueOf(normalizedTypeName);
            } catch (IllegalArgumentException e) {
                
            }
        }
        
        switch (jdbcType) {
            case Types.BIT: return MySQLDataType.BIT;
            case Types.TINYINT: return MySQLDataType.TINYINT;
            case Types.SMALLINT: return MySQLDataType.SMALLINT;
            case Types.INTEGER: return MySQLDataType.INT;
            case Types.BIGINT: return MySQLDataType.BIGINT;
            case Types.FLOAT: case Types.REAL: return MySQLDataType.FLOAT;
            case Types.DOUBLE: return MySQLDataType.DOUBLE;
            case Types.DECIMAL: return MySQLDataType.DECIMAL;
            case Types.NUMERIC: return MySQLDataType.NUMERIC;
            case Types.CHAR: return MySQLDataType.CHAR;
            case Types.VARCHAR: case Types.LONGVARCHAR: return MySQLDataType.VARCHAR;
            case Types.BINARY: return MySQLDataType.BINARY;
            case Types.VARBINARY: case Types.LONGVARBINARY: return MySQLDataType.VARBINARY;
            case Types.DATE: return MySQLDataType.DATE;
            case Types.TIME: return MySQLDataType.TIME;
            case Types.TIMESTAMP: return MySQLDataType.TIMESTAMP;
            case Types.BLOB: return MySQLDataType.BLOB;
            case Types.CLOB: return MySQLDataType.TEXT;
            case Types.OTHER: return MySQLDataType.JSON;
            case Types.BOOLEAN: return MySQLDataType.BOOLEAN;
            default: return MySQLDataType.STRING;
        }
    }

    public enum MySQLDataType {
        BIT, TINYINT, SMALLINT, MEDIUMINT, INT, BIGINT,
        FLOAT, DOUBLE, DECIMAL, NUMERIC,
        STRING, CHAR, VARCHAR, TINYTEXT, TEXT, MEDIUMTEXT, LONGTEXT, ENUM, SET,
        BINARY, VARBINARY, TINYBLOB, BLOB, MEDIUMBLOB, LONGBLOB,
        DATE, TIME, DATETIME, TIMESTAMP, YEAR,
        BOOLEAN, JSON, UUID
    }
}








