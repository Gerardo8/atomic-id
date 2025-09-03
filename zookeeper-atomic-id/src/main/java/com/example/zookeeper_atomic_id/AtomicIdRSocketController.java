package com.example.zookeeper_atomic_id;

import lombok.RequiredArgsConstructor;
import org.springframework.messaging.handler.annotation.DestinationVariable;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.stereotype.Controller;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.Executors;

@Controller
@RequiredArgsConstructor
public class AtomicIdRSocketController {

    private final CuratorClient curatorClient;

    @MessageMapping("atomic.id.{path}.increment")
    public Mono<AtomicId> increment(@DestinationVariable String path) {

        return Mono.fromCallable(() -> this.curatorClient.increment(path))
                .subscribeOn(Schedulers.fromExecutor(Executors.newVirtualThreadPerTaskExecutor()))
                .doOnNext(System.out::println)
                .map(AtomicId::new);
    }

}
