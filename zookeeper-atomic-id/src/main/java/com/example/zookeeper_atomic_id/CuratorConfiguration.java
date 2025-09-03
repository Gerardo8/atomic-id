package com.example.zookeeper_atomic_id;

import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class CuratorConfiguration {

    @Bean
    public RetryPolicy retryPolicy() {

        return new ExponentialBackoffRetry(1000, 3);
    }

    @Bean
    public CuratorFramework curatorFramework() {

        final CuratorFramework curatorFramework = CuratorFrameworkFactory.newClient("localhost:2181", this.retryPolicy());

        curatorFramework.start();

        return curatorFramework;
    }

}
