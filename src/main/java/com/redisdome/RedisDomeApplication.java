package com.redisdome;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Boot 应用启动类。
 *
 * <p>{@link SpringBootApplication} 是组合注解，包含组件扫描、自动配置和配置类声明。
 * 当前项目中的 Redis 读写分离配置类也会通过组件扫描被 Spring 发现并装配。</p>
 */
@SpringBootApplication
public class RedisDomeApplication {

    /**
     * 应用程序入口方法。
     *
     * @param args JVM 启动参数或命令行参数，Spring Boot 会把它们传入应用上下文。
     */
    public static void main(String[] args) {
        SpringApplication.run(RedisDomeApplication.class, args);
    }

}
