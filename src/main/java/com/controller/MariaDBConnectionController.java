
 
package com.controller;

import java.util.HashMap;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.dto.MariadbConnectionRequestDTO;
import com.dto.MariadbConnectionResponseDTO;
import com.dto.MariadbConnectionRequestDTO;
import com.service.MariadbConnectionService;

@RestController

@RequestMapping("mariadb/api/mariadb")
@CrossOrigin(origins = "*")
public class MariaDBConnectionController {

    @Autowired
    private MariadbConnectionService mySQLConnectionService;

    @PostMapping("/test-connection")
    public MariadbConnectionResponseDTO testConnection(@RequestBody MariadbConnectionRequestDTO requestDTO) {
        return mySQLConnectionService.testConnection(requestDTO);
    }
    
    @GetMapping("/databases")
    public ResponseEntity<Map<String, Object>> getDatabases() {
        Map<String, Object> response = new HashMap<>();
        
        try {
            MariadbConnectionRequestDTO storedConfig = mySQLConnectionService.getStoredConnectionConfig();
            
            if (storedConfig == null) {
                response.put("success", false);
                response.put("message", "No MySQL connection stored. Please test connection first.");
                return ResponseEntity.status(400).body(response);
            }
            
            MariadbConnectionResponseDTO dbResponse = mySQLConnectionService.getDatabases(storedConfig);
            
            response.put("success", dbResponse.isSuccess());
            response.put("message", dbResponse.getMessage());
            response.put("data", dbResponse.getData());
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            response.put("success", false);
            response.put("message", "Failed to get databases: " + e.getMessage());
            return ResponseEntity.status(500).body(response);
        }
    }
    
    
    @GetMapping("/databases/{databaseName}/tables")
    public ResponseEntity<Map<String, Object>> getTablesByPath(@PathVariable String databaseName) {
        Map<String, Object> response = new HashMap<>();
        
        try {
            MariadbConnectionRequestDTO storedConfig = mySQLConnectionService.getStoredConnectionConfig();
            
            if (storedConfig == null) {
                response.put("success", false);
                response.put("message", "No MySQL connection stored. Please test connection first.");
                return ResponseEntity.status(400).body(response);
            }
            
            storedConfig.setDatabase(databaseName);
            MariadbConnectionResponseDTO tablesResponse = mySQLConnectionService.getTables(storedConfig);
            
            response.put("success", tablesResponse.isSuccess());
            response.put("message", tablesResponse.getMessage());
            response.put("data", tablesResponse.getData());
            response.put("database", databaseName);
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            response.put("success", false);
            response.put("message", "Failed to get tables: " + e.getMessage());
            return ResponseEntity.status(500).body(response);
        }
    }
    
   
    @GetMapping("/tables")
    public ResponseEntity<Map<String, Object>> getTables(@RequestParam String database) {
        return getTablesByPath(database);
    }
}