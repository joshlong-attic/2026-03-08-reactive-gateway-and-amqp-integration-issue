package com.example.gateway;

import org.reactivestreams.Publisher;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.integration.amqp.dsl.Amqp;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ResponseBody;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static com.example.gateway.GatewayApplication.TOPIC;

//@EnableIntegration
@SpringBootApplication
public class GatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }

    static final String TOPIC = "mogul-settings-events";


    @Bean
    RouteLocator gateway(RouteLocatorBuilder routeLocatorBuilder) {
        return routeLocatorBuilder
                .routes() // this works
                .route(r -> r.path("/hello").uri("https://www.adobe.com"))
                .build();
    }

    @Bean
    IntegrationFlow integrationFlow(ConnectionFactory connectionFactory) {
        return IntegrationFlow
                .from(Amqp.inboundAdapter(connectionFactory, TOPIC))
                .handle(String.class, (payload, _) -> {
                    IO.println("got a result " + payload);
                    return null;
                })
                .get();
    }

    @Bean
    ApplicationRunner applicationRunner(AmqpTemplate trigger) {
        return args -> {

            var payload = UUID.randomUUID().toString();
            IO.println("triggering " + payload);
            var messageProperties = new MessageProperties();
            messageProperties.setContentType(MediaType.TEXT_PLAIN.toString());
            var message = new Message(payload.getBytes(StandardCharsets.UTF_8),
                    messageProperties);
            trigger.send(TOPIC, TOPIC, message);
        };
    }
}
//
//@Controller
//@ResponseBody
//class MyController {
//
//    private final AmqpTemplate trigger;
//
//    MyController(AmqpTemplate trigger) {
//        this.trigger = trigger;
//    }
//
//    @GetMapping("/trigger")
//    Publisher<Boolean> trigger() {
//        return Mono
//                .fromCallable(() -> {
//                    var payload = UUID.randomUUID().toString();
//                    IO.println("triggering " + payload);
//                    var messageProperties = new MessageProperties();
//                    messageProperties.setContentType(MediaType.TEXT_PLAIN.toString());
//                    var message = new Message(payload.getBytes(StandardCharsets.UTF_8),
//                            messageProperties);
//                    this.trigger.send(TOPIC, TOPIC, message);
//                    return true;
//                })
//                .subscribeOn(Schedulers.boundedElastic());
//    }
//}


@Configuration
class MyAmqpConfiguration {

    @Bean
    Exchange exchange() {
        return ExchangeBuilder
                .directExchange(TOPIC)
                .durable(true)
                .build();
    }

    @Bean
    Queue queue() {
        return QueueBuilder
                .durable(TOPIC)
                .build();
    }

    @Bean
    Binding binding(Queue queue, Exchange exchange) {
        return BindingBuilder
                .bind(queue)
                .to(exchange)
                .with(TOPIC)
                .noargs();
    }
}