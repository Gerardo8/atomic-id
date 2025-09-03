package com.example.zookeeper_atomic_id;

import lombok.RequiredArgsConstructor;
import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.atomic.AtomicValue;
import org.apache.curator.framework.recipes.atomic.DistributedAtomicLong;
import org.apache.curator.framework.recipes.atomic.PromotedToLock;
import org.apache.zookeeper.data.Stat;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
@RequiredArgsConstructor
public class CuratorClient {

    private final CuratorFramework curatorFramework;
    private final RetryPolicy retryPolicy;

    public Long increment(final String path) throws Exception {

        final var distributedAtomicLong = this.getDistributedAtomicLong(path);

        try {

            final AtomicValue<Long> increment = distributedAtomicLong.increment();

            if (increment.succeeded()) {
                return increment.postValue();
            } else {
                throw new RuntimeException();
            }

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public void start() {
        this.curatorFramework.start();
    }

    public void close() {
        this.curatorFramework.close();
    }

    private DistributedAtomicLong getDistributedAtomicLong(final String path) {

        final var promotedToLock = PromotedToLock.builder()
                .lockPath(String.format("/distributed_atomic_long/%s/lock", path))
                .retryPolicy(this.retryPolicy)
                .build();

        return new DistributedAtomicLong(
                this.curatorFramework,
                String.format("/distributed_atomic_long/%s/counter", path),
                this.retryPolicy,
                promotedToLock
        );
    }
}
