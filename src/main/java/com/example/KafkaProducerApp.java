package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Scanner;
import java.util.concurrent.*;

public class KafkaProducerApp {

    public static void main(String[] args) {
        Properties properties = new Properties();

        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (Producer<String, String> producer = new KafkaProducer<>(properties);
             Scanner scanner = new Scanner(System.in)) {

            ExecutorService executor = Executors.newSingleThreadExecutor();

            int i = 0;

            while (true) {

                String key = "key-" + i;
                String value = "Hello Kafka Message " + i;

                ProducerRecord<String, String> record =
                        new ProducerRecord<>("demo-topic", key, value);

                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        System.out.printf(
                                "Sent: %s -> Partition: %d, Offset: %d%n",
                                value,
                                metadata.partition(),
                                metadata.offset()
                        );
                    } else {
                        exception.printStackTrace();
                    }
                });

                i++;

                System.out.println("Press ENTER to stop, or wait 2 seconds to continue...");

                Future<String> input = executor.submit(scanner::nextLine);

                try {
                    input.get(2, TimeUnit.SECONDS);

                    // User entered something
                    System.out.println("Stopping...");
                    break;

                } catch (TimeoutException | InterruptedException | ExecutionException e) {
                    // No input after 2 seconds
                    input.cancel(true);

                    System.out.println("No input. Continuing...");
                }
            }

            executor.shutdownNow();
        }
    }
}
