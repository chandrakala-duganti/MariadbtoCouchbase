






package com.controller;

import com.dto.MariadbConnectionRequestDTO;
import com.dto.MariadbConnectionResponseDTO;
import com.service.MariadbMetadataService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

@RestController

@RequestMapping("mariadb/api/mariadb")
@CrossOrigin(origins = "*")
public class MariadbMetadataController {

    @Autowired
    private MariadbMetadataService mySQLMetadataService;

    
    @PostMapping("/metadata")
    public MariadbConnectionResponseDTO getMetadataPost(@RequestBody MariadbConnectionRequestDTO requestDTO) {
        return mySQLMetadataService.getMetadata(requestDTO);
    }

   
    @GetMapping("/metadata")
    public MariadbConnectionResponseDTO getMetadata(
            @RequestParam String host,
            @RequestParam String port,
            @RequestParam String username,
            @RequestParam String password,
            @RequestParam(required = false) String database,
            @RequestParam(required = false) Boolean useSSL,
            @RequestParam(required = false) Boolean allowPublicKeyRetrieval,
            @RequestParam(required = false) String serverTimezone,
            @RequestParam(required = false) Integer connectTimeout,
            @RequestParam(required = false) Integer socketTimeout,
            @RequestParam(required = false) String characterEncoding,
            @RequestParam(required = false) Boolean autoReconnect,
            @RequestParam(required = false) String customParameters,
            @RequestParam(required = false) String[] tableTypes) {
        
        
        MariadbConnectionRequestDTO requestDTO = new MariadbConnectionRequestDTO();
        requestDTO.setHost(host);
        requestDTO.setPort(port);
        requestDTO.setUsername(username);
        requestDTO.setPassword(password);
        requestDTO.setDatabase(database);
        requestDTO.setUseSSL(useSSL);
        requestDTO.setAllowPublicKeyRetrieval(allowPublicKeyRetrieval);
        requestDTO.setServerTimezone(serverTimezone);
        requestDTO.setConnectTimeout(connectTimeout);
        requestDTO.setSocketTimeout(socketTimeout);
        requestDTO.setCharacterEncoding(characterEncoding);
        requestDTO.setAutoReconnect(autoReconnect);
        requestDTO.setCustomParameters(customParameters);
        requestDTO.setTableTypes(tableTypes);
        
        return mySQLMetadataService.getMetadata(requestDTO);
    }
}
