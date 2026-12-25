package com.exchange.admin;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Admin peripheral service: REST API, Flyway migrations, Kafka audit ingestion (phase 6). */
@SpringBootApplication
public class AdminApplication {

    static {
        // 机器人模块访问币安（REST 测试 + WebSocket 行情）时需要读取 Windows 系统代理。
        // JVM 默认关闭该行为，且属性必须在 ProxySelector 首次初始化前设置；放在启动类静态块，
        // 保证早于所有 Spring Bean（与源项目 MeApplication 保持一致）。
        System.setProperty("java.net.useSystemProxies", "true");
    }

    public static void main(String[] args) {
        SpringApplication.run(AdminApplication.class, args);
    }
}