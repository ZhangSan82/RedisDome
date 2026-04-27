package com.redisdome;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Spring Boot 应用上下文启动测试。
 *
 * <p>这个测试用于验证当前项目的 Bean 装配是否正常。
 * 对本项目来说，它能覆盖 Redis 读写分离相关配置类是否能被 Spring 正确加载。</p>
 */
@SpringBootTest
class RedisDomeApplicationTests {

    /**
     * 验证 Spring 应用上下文可以成功启动。
     *
     * <p>方法体为空是正常的：只要 Spring Boot 能完成启动且不抛异常，
     * 这个测试就通过。</p>
     */
    @Test
    void contextLoads() {
    }

}
