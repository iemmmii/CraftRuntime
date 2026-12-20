package com.patchcraft.runtime.app.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Exposes interactive OpenAPI 3 / Swagger UI documentation at `/swagger-ui/index.html`
 * and machine-readable spec at `/v3/api-docs`.
 */
@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI craftRuntimeOpenApi() {
        final String schemeName = "bearerAuth";
        return new OpenAPI()
                .info(new Info()
                        .title("CraftRuntime Control Plane API")
                        .version("0.1.0")
                        .description("Distributed Coding Agent Orchestrator, Docker Warm Sandbox Pool, Event Sourcing/SSE, Stateless HITL Approval, Time-Travel Forking, OpenAI-Compatible LLM Gateway, and MCP Tool Registry.")
                        .contact(new Contact().name("PatchCraft Suite").url("https://github.com/iemmmii/CraftRuntime")))
                .addSecurityItem(new SecurityRequirement().addList(schemeName))
                .components(new Components()
                        .addSecuritySchemes(schemeName, new SecurityScheme()
                                .name(schemeName)
                                .type(SecurityScheme.Type.HTTP)
                                .scheme("bearer")
                                .bearerFormat("JWT")));
    }
}
