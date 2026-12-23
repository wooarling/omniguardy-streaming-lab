package com.omniguardy.streaminglab.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class OpenApiConfiguration {

    @Bean
    OpenAPI streamingOpenApi() {
        return new OpenAPI().info(new Info()
                .title("OmniGuardy Streaming Lab")
                .description("JPEG 스트리밍 실험의 세션 상태와 프레임 접수·분석 결과를 조회합니다.")
                .version("2"));
    }
}
