package com.controller;

import com.service.CDCService;
import com.dto.CDCStatusResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController

@RequestMapping("mariadb/api/cdc")
public class CDCController {

    @Autowired
    private CDCService cdcService;

    
    @GetMapping("/status")
    public ResponseEntity<CDCStatusResponse> getCDCStatus(
            @RequestParam String database,
            @RequestParam String tableName) {
        boolean isRunning = cdcService.isCDCRunning(database, tableName);
        return ResponseEntity.ok(new CDCStatusResponse(isRunning,
            "CDC is " + (isRunning ? "running" : "not running") + " for table: " + database + "." + tableName));
    }

   
    @PostMapping("/stop")
    public ResponseEntity<CDCStatusResponse> stopCDC(
            @RequestParam String database,
            @RequestParam String tableName) {
        try {
            cdcService.stopCDC(database, tableName);
            return ResponseEntity.ok(new CDCStatusResponse(true,
                "CDC stopped successfully for table: " + database + "." + tableName));
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                .body(new CDCStatusResponse(false, "Failed to stop CDC: " + e.getMessage()));
        }
    }

    
    @PostMapping("/stop-all")
    public ResponseEntity<CDCStatusResponse> stopAllCDC() {
        try {
            cdcService.stopAllCDC();
            return ResponseEntity.ok(new CDCStatusResponse(true, "All CDC processes stopped successfully"));
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                .body(new CDCStatusResponse(false, "Failed to stop all CDC: " + e.getMessage()));
        }
    }
}