


package com.controller;

import com.service.WebSocketProgressService;
import org.springframework.web.bind.annotation.*;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@RestController

@RequestMapping("mariadb/api/websocket")
public class WebSocketController {

    private final WebSocketProgressService webSocketProgressService;
    
    
    private final Map<String, Thread> activeSimulations = new HashMap<>();
    
    public WebSocketController(WebSocketProgressService webSocketProgressService) {
        this.webSocketProgressService = webSocketProgressService;
    }

   

   
    @PostMapping("/send-initial")
    public Map<String, Object> sendInitialTotal(@RequestBody Map<String, Object> request) {
        String jobId = (String) request.getOrDefault("jobId", "TEST_" + System.currentTimeMillis());
        long totalRows = Long.parseLong(request.getOrDefault("totalRows", "5000").toString());
        int totalTables = Integer.parseInt(request.getOrDefault("totalTables", "3").toString());
        
        webSocketProgressService.sendInitialTotal(jobId, totalRows, totalTables);
        
        return Map.of(
            "success", true,
            "message", "INITIAL_TOTAL message sent",
            "jobId", jobId,
            "totalRows", totalRows,
            "totalTables", totalTables,
            "type", "INITIAL_TOTAL"
        );
    }

    
    @PostMapping("/simulate")
    public Map<String, Object> simulateMigration(@RequestBody(required = false) Map<String, Object> request) {
        if (request == null) {
            request = new HashMap<>();
        }
        
      
        String jobId = (String) request.getOrDefault("jobId", "SIM_" + System.currentTimeMillis());
        long totalRows = Long.parseLong(request.getOrDefault("totalRows", "10000").toString());
        int totalTables = Integer.parseInt(request.getOrDefault("totalTables", "8").toString());
        int durationSeconds = Integer.parseInt(request.getOrDefault("durationSeconds", "30").toString());
        int speed = Integer.parseInt(request.getOrDefault("speed", "500").toString());
        
        
        if (activeSimulations.containsKey(jobId)) {
            activeSimulations.get(jobId).interrupt();
            activeSimulations.remove(jobId);
        }
        
        
        Thread simulationThread = new Thread(() -> {
            try {
                long startTime = System.currentTimeMillis();
                
                
                webSocketProgressService.sendInitialTotal(jobId, totalRows, totalTables);
                Thread.sleep(1000);
                
               
                int updateInterval = 2000; 
                long elapsedTime = 0;
                long totalTime = durationSeconds * 1000L;
                
                while (elapsedTime < totalTime) {
                   
                    double progressPercent = (double) elapsedTime / totalTime;
                    long migratedRows = (long) (totalRows * progressPercent);
                    int completedTables = (int) (totalTables * progressPercent);
                    
                   
                    migratedRows = Math.min(migratedRows, totalRows);
                    completedTables = Math.min(completedTables, totalTables);
                    
                   
                    
                    
                    Thread.sleep(updateInterval);
                    elapsedTime = System.currentTimeMillis() - startTime;
                }
                
                
                
                webSocketProgressService.sendMigrationCompleted(
                	    jobId,                 
                	    totalRows,              
                	    totalRows,              
                	    totalRows,              
                	    totalRows,              
                	    totalTables,            
                	    durationSeconds * 1000L, 
                	    speed                   
                	);

                
            } catch (InterruptedException e) {
                
                webSocketProgressService.sendError(jobId, "Simulation stopped by user");
            } finally {
                activeSimulations.remove(jobId);
            }
        });
        
        simulationThread.start();
        activeSimulations.put(jobId, simulationThread);
        
        return Map.of(
            "success", true,
            "message", "Migration simulation started",
            "jobId", jobId,
            "totalRows", totalRows,
            "totalTables", totalTables,
            "durationSeconds", durationSeconds,
            "speed", speed,
            "updateInterval", "2 seconds"
        );
    }

  
    @PostMapping("/send-progress")
    public Map<String, Object> sendProgressUpdate(@RequestBody Map<String, Object> request) {
        String jobId = (String) request.getOrDefault("jobId", "PROG_" + System.currentTimeMillis());
        long migrated = Long.parseLong(request.getOrDefault("migrated", "3500").toString());
        long total = Long.parseLong(request.getOrDefault("total", "10000").toString());
        int speed = Integer.parseInt(request.getOrDefault("speed", "450").toString());
        int completedTables = Integer.parseInt(request.getOrDefault("completedTables", "3").toString());
        

        
        return Map.of(
            "success", true,
            "message", "Progress update sent",
            "jobId", jobId,
            "migrated", migrated,
            "total", total,
            "remaining", total - migrated,
            "speed", speed,
            "completedTables", completedTables
        );
    }

    
    @PostMapping("/send-completed")
    public Map<String, Object> sendMigrationCompleted(@RequestBody Map<String, Object> request) {
        String jobId = (String) request.getOrDefault("jobId", "COMPLETE_" + System.currentTimeMillis());
        long migrated = Long.parseLong(request.getOrDefault("migrated", "10000").toString());
        long total = Long.parseLong(request.getOrDefault("total", "10000").toString());
        int totalTables = Integer.parseInt(request.getOrDefault("totalTables", "8").toString());
        long durationSeconds = Long.parseLong(request.getOrDefault("durationSeconds", "45").toString());
        int averageSpeed = Integer.parseInt(request.getOrDefault("averageSpeed", "222").toString());
        

        webSocketProgressService.sendMigrationCompleted(
        	    jobId,                  
        	    migrated,               
        	    total,                  
        	    migrated,               
        	    migrated,               
        	    totalTables,            
        	    durationSeconds * 1000L, 
        	    averageSpeed            
        	);

        
        return Map.of(
            "success", true,
            "message", "Migration completed message sent",
            "jobId", jobId,
            "migrated", migrated,
            "total", total,
            "totalTables", totalTables,
            "durationSeconds", durationSeconds,
            "averageSpeed", averageSpeed
        );
    }

   
    @PostMapping("/stop-simulation")
    public Map<String, Object> stopSimulation(@RequestBody Map<String, Object> request) {
        String jobId = (String) request.get("jobId");
        
        if (jobId == null || jobId.isEmpty()) {
            return Map.of(
                "success", false,
                "message", "jobId is required"
            );
        }
        
        if (activeSimulations.containsKey(jobId)) {
            activeSimulations.get(jobId).interrupt();
            activeSimulations.remove(jobId);
            webSocketProgressService.sendError(jobId, "Simulation stopped by user");
            
            return Map.of(
                "success", true,
                "message", "Simulation stopped",
                "jobId", jobId
            );
        } else {
            return Map.of(
                "success", false,
                "message", "No active simulation found with jobId: " + jobId,
                "jobId", jobId
            );
        }
    }

    
    @GetMapping("/active-simulations")
    public Map<String, Object> getActiveSimulations() {
        return Map.of(
            "success", true,
            "activeCount", activeSimulations.size(),
            "activeJobIds", activeSimulations.keySet()
        );
    }

  
    @GetMapping("/test-connection")
    public Map<String, Object> testConnection() {
        String jobId = "CONN_TEST_" + System.currentTimeMillis();
        
        
        webSocketProgressService.sendStatus(jobId, "TEST", "WebSocket connection test");
        
        return Map.of(
            "success", true,
            "message", "WebSocket test message sent",
            "jobId", jobId,
            "timestamp", System.currentTimeMillis(),
            "endpoints", Map.of(
                "sendInitial", "POST /api/websocket/send-initial",
                "simulate", "POST /api/websocket/simulate",
                "sendProgress", "POST /api/websocket/send-progress",
                "sendCompleted", "POST /api/websocket/send-completed",
                "stopSimulation", "POST /api/websocket/stop-simulation",
                "activeSimulations", "GET /api/websocket/active-simulations"
            )
        );
    }

    
    @PostMapping("/send-error")
    public Map<String, Object> sendErrorMessage(@RequestBody Map<String, Object> request) {
        String jobId = (String) request.getOrDefault("jobId", "ERROR_" + System.currentTimeMillis());
        String errorMessage = (String) request.getOrDefault("error", "Test error message");
        
        webSocketProgressService.sendError(jobId, errorMessage);
        
        return Map.of(
            "success", true,
            "message", "Error message sent",
            "jobId", jobId,
            "error", errorMessage
        );
    }
}





