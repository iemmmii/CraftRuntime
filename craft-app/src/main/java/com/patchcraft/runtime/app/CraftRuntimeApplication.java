package com.patchcraft.runtime.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = "com.patchcraft.runtime")
@EntityScan(basePackages = "com.patchcraft.runtime")
@EnableJpaRepositories(basePackages = "com.patchcraft.runtime")
@EnableScheduling
public class CraftRuntimeApplication {
    public static void main(String[] args) {
        SpringApplication.run(CraftRuntimeApplication.class, args);
    }
}
