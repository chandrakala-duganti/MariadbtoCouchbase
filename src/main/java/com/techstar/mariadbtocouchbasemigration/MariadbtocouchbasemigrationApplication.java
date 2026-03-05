





package com.techstar.mariadbtocouchbasemigration;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(exclude = {DataSourceAutoConfiguration.class})
@EnableScheduling
@ComponentScan("com")  // Scan everything under 'com' package
public class MariadbtocouchbasemigrationApplication {
    public static void main(String[] args) {
        SpringApplication.run(MariadbtocouchbasemigrationApplication.class, args);
    }
}
