package com.kovisoft.kafka.learning.common.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class UserEvent {

    private UUID id;

    private String action;

    private Map<String, Object> data;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant occurredAt;

}
