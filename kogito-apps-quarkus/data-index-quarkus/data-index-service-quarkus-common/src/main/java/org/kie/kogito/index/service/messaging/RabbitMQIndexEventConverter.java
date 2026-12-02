/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.kie.kogito.index.service.messaging;

import java.lang.reflect.Type;
import java.net.URI;
import java.time.OffsetDateTime;
import java.util.Iterator;
import java.util.Map;

import org.eclipse.microprofile.reactive.messaging.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.smallrye.reactive.messaging.MessageConverter;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * IOPS patch: converts RabbitMQ incoming messages into Data Index indexable events.
 * <p>
 * The runtime side publishes CloudEvents in structured JSON mode (the whole message
 * body is the CloudEvent JSON: specversion/type/source/id/time/data + kogito*
 * extension attributes), produced with the official
 * {@code KogitoDataEventSerializationHelper} contract. This converter parses the
 * payload into a {@link CloudEvent} and delegates to {@link IndexEventConverterHelper},
 * mirroring the HTTP path (QuarkusIndexEventConverter).
 */
@ApplicationScoped
public class RabbitMQIndexEventConverter implements MessageConverter {

    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitMQIndexEventConverter.class);

    private static final String PROCESS_INSTANCE_EVENT = "org.kie.kogito.event.process.ProcessInstanceDataEvent";
    private static final String USER_TASK_INSTANCE_EVENT = "org.kie.kogito.event.usertask.UserTaskInstanceDataEvent";
    private static final String PROCESS_DEFINITION_EVENT = "org.kie.kogito.event.process.ProcessDefinitionDataEvent";
    private static final String JOB_EVENT = "org.kie.kogito.index.event.KogitoJobCloudEvent";

    @Inject
    RabbitMQIndexEventConverter(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    private ObjectMapper objectMapper;
    private IndexEventConverterHelper converter;

    @PostConstruct
    void init() {
        converter = new IndexEventConverterHelper(objectMapper);
    }

    @Override
    public int getPriority() {
        return CONVERTER_DEFAULT_PRIORITY - 2;
    }

    @Override
    public boolean canConvert(Message<?> message, Type type) {
        Object payload = message.getPayload();
        return (payload instanceof Buffer || payload instanceof byte[] || payload instanceof String
                || payload instanceof JsonObject || payload instanceof JsonArray)
                && (type.getTypeName().equals(PROCESS_INSTANCE_EVENT)
                        || type.getTypeName().equals(USER_TASK_INSTANCE_EVENT)
                        || type.getTypeName().equals(PROCESS_DEFINITION_EVENT)
                        || type.getTypeName().equals(JOB_EVENT));
    }

    @Override
    public Message<?> convert(Message<?> message, Type type) {
        return message.withPayload(convertPayload(toBytes(message.getPayload()), type));
    }

    private byte[] toBytes(Object payload) {
        if (payload instanceof Buffer buffer) {
            return buffer.getBytes();
        }
        if (payload instanceof byte[] bytes) {
            return bytes;
        }
        if (payload instanceof JsonObject jsonObject) {
            return Buffer.buffer(jsonObject.encode()).getBytes();
        }
        if (payload instanceof JsonArray jsonArray) {
            return Buffer.buffer(jsonArray.encode()).getBytes();
        }
        return ((String) payload).getBytes();
    }

    private Object convertPayload(byte[] raw, Type type) {
        try {
            JsonNode root = objectMapper.readTree(raw);
            CloudEventBuilder builder = CloudEventBuilder.v1()
                    .withId(root.hasNonNull("id") ? root.get("id").asText() : "")
                    .withType(root.get("type").asText())
                    .withSource(URI.create(root.get("source").asText()));
            if (root.hasNonNull("subject")) {
                builder.withSubject(root.get("subject").asText());
            }
            if (root.hasNonNull("time")) {
                builder.withTime(OffsetDateTime.parse(root.get("time").asText()));
            }
            if (root.hasNonNull("datacontenttype")) {
                builder.withDataContentType(root.get("datacontenttype").asText());
            }
            if (root.hasNonNull("data")) {
                byte[] data = objectMapper.writeValueAsBytes(root.get("data"));
                builder.withData("application/json", data);
            }
            // extension attributes (kogito* and custom such as iopstenant)
            Iterator<Map.Entry<String, JsonNode>> fields = root.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                String name = field.getKey();
                if (name.equals("specversion") || name.equals("id") || name.equals("type") || name.equals("source")
                        || name.equals("subject") || name.equals("time") || name.equals("datacontenttype")
                        || name.equals("data") || name.equals("dataschema")) {
                    continue;
                }
                JsonNode value = field.getValue();
                if (value.isTextual()) {
                    builder.withExtension(name, value.asText());
                } else if (value.isNumber()) {
                    builder.withExtension(name, value.numberValue().toString());
                } else if (value.isBoolean()) {
                    builder.withExtension(name, String.valueOf(value.asBoolean()));
                }
            }
            CloudEvent cloudEvent = builder.build();
            return converter.convert(cloudEvent, type);
        } catch (Exception e) {
            LOGGER.error("Failed to convert RabbitMQ event payload to {}", type.getTypeName(), e);
            throw new IllegalArgumentException("Failed to convert RabbitMQ event payload", e);
        }
    }
}
