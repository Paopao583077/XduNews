package com.heima.kafka.sample;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * 简单的消息处理器 - 避免RocksDB问题
 * 从 itcast-topic-input 读取消息，处理后发送到 itcast-topic-out
 */
public class SimpleMessageProcessor {

    public static void main(String[] args) {
        // 创建消费者和生产者
        KafkaConsumer<String, String> consumer = createConsumer();
        KafkaProducer<String, String> producer = createProducer();

        // 订阅输入topic
        consumer.subscribe(Collections.singletonList("itcast-topic-input"));

        System.out.println("简单消息处理器启动，等待处理消息...");

        try {
            while (true) {
                // 拉取消息
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, String> record : records) {
                    String inputMessage = record.value();
                    System.out.println("接收到消息: " + inputMessage);
                    
                    // 简单处理：分词
                    String[] words = inputMessage.split(" ");
                    for (String word : words) {
                        // 发送处理后的消息到输出topic
                        ProducerRecord<String, String> outputRecord = 
                            new ProducerRecord<>("itcast-topic-out", word);
                        producer.send(outputRecord);
                        System.out.println("发送处理后的词: " + word);
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            consumer.close();
            producer.close();
        }
    }

    private static KafkaConsumer<String, String> createConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "simple-processor-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, 
                 "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, 
                 "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        
        return new KafkaConsumer<>(props);
    }

    private static KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, 
                 "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, 
                 "org.apache.kafka.common.serialization.StringSerializer");
        
        return new KafkaProducer<>(props);
    }
}