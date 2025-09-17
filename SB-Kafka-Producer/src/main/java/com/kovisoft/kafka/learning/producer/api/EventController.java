package com.kovisoft.kafka.learning.producer.api;

import com.kovisoft.kafka.learning.common.model.UserEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.params.shadow.com.univocity.parsers.common.record.RecordMetaData;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/events")
public class EventController {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;

    public EventController(KafkaTemplate<String, Object> kafkaTemplate, @Value("${app.topic}") String topic){
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;

    }

    @PostMapping
    public CompletableFuture<ResponseEntity<?>> publish(@RequestBody UserEvent event){
        UserEvent toSend = normalize(event);
        String key = Optional.ofNullable(toSend.getId()).map(UUID::toString).orElse(null);

        CompletableFuture<SendResult<String, Object>> fut = kafkaTemplate.send(topic, key, toSend);
        return fut.thenApply(res -> {
            RecordMetadata md = res.getRecordMetadata();
            return ResponseEntity.accepted().body(Map.of(
                    "topic", md.topic(),
                    "partition", md.partition(),
                    "offset", md.offset(),
                    "timestamp", md.timestamp(),
                    "key", key
            ));
        });
    }

    @GetMapping("/test")
    public CompletableFuture<ResponseEntity<?>> test(@RequestParam(name = "action", defaultValue = "USER_TEST") String action){
        UserEvent evt = UserEvent.builder()
                .id(UUID.randomUUID())
                .action(action)
                .data(Map.of("hello", "world"))
                .occurredAt(Instant.now())
                .build();
        return publish(evt);
    }

    private static UserEvent normalize(UserEvent e){
        return UserEvent.builder()
                .id(Optional.ofNullable(e.getId()).orElse(UUID.randomUUID()))
                .action(e.getAction())
                .data(Optional.ofNullable(e.getData()).orElse(Map.of()))
                .occurredAt(Optional.ofNullable(e.getOccurredAt()).orElse(Instant.now()))
                .build();
    }
}
