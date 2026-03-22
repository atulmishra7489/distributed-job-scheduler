package com.jobscheduler.config;

import com.jobscheduler.event.JobCreatedEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka configuration: topics, producer, consumer, listener factory.
 * Uses manual ack mode; key=jobId for partition ordering.
 */
@Configuration
public class KafkaConfig {

    public static final String JOB_EVENTS_TOPIC = "job-events";
    public static final String JOB_EVENTS_DLQ_TOPIC = "job-events-dlq";
    public static final String CONSUMER_GROUP_ID = "job-workers";

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /** Producer for JobCreatedEvent. Key=String (jobId), Value=Json. */
    @Bean
    public ProducerFactory<String, JobCreatedEvent> jobProducerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }

    /** Main topic: 3 partitions for parallelism, 1 replica (dev). */
    @Bean
    public NewTopic jobEventsTopic() {
        return TopicBuilder.name(JOB_EVENTS_TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }

    /** Dead-letter topic for jobs that exceeded max retries. */
    @Bean
    public NewTopic jobEventsDlqTopic() {
        return TopicBuilder.name(JOB_EVENTS_DLQ_TOPIC)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public KafkaTemplate<String, JobCreatedEvent> jobKafkaTemplate(ProducerFactory<String, JobCreatedEvent> producerFactory) {
        KafkaTemplate<String, JobCreatedEvent> template = new KafkaTemplate<>(producerFactory);
        return template;
    }

    /** Consumer: manual commit disabled, JsonDeserializer for JobCreatedEvent. */
    @Bean
    public ConsumerFactory<String, JobCreatedEvent> jobConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.jobscheduler.event");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, JobCreatedEvent.class);

        return new DefaultKafkaConsumerFactory<>(props);
    }

    /** Listener factory with MANUAL_IMMEDIATE ack - offset committed only on ack. */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, JobCreatedEvent> jobKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, JobCreatedEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(jobConsumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
