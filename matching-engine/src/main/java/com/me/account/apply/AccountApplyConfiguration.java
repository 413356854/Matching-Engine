package com.me.account.apply;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/** 注册账户并行 apply 的配置属性。 */
@Configuration
@EnableConfigurationProperties(AccountApplyProperties.class)
public class AccountApplyConfiguration {
}
