package com.example.atomic_id_client;

import lombok.RequiredArgsConstructor;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.data.method.annotation.SubscriptionMapping;
import org.springframework.messaging.rsocket.RSocketRequester;
import org.springframework.stereotype.Controller;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.concurrent.Executors;

@Controller
@RequiredArgsConstructor
public class AtomicIdClientRestController {

    private final RSocketRequester rSocketRequester;

    @QueryMapping
    public Mono<String> required() {

        return Mono.just("required");
    }

    @SubscriptionMapping
    public Flux<AtomicIdResponse> increment(@Argument final String path, @Argument final Integer times) {

        return Flux.range(0, times)
                .window(10_000)
                .flatMap(flux -> flux.parallel()
                        .flatMap(request -> this.atomicIdMono(request, path))
                        .sequential())
                .subscribeOn(Schedulers.boundedElastic());
    }

    private Mono<AtomicIdResponse> atomicIdMono(final Integer request, final String path) {

        return this.rSocketRequester.route("atomic.id.{path}.increment", path)
                .retrieveMono(AtomicId.class)
                //.subscribeOn(Schedulers.fromExecutor(Executors.newVirtualThreadPerTaskExecutor()))
                //.subscribeOn(Schedulers.boundedElastic())
                .map(atomicId -> new AtomicIdResponse(request, String.valueOf(atomicId.id())))
                .doOnNext(System.out::println);
    }
}
