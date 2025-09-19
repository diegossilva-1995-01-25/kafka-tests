package br.com.dss.kafka_test.consumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

/**
 * Digite isso no cmd em C:/kafka
 * .\bin\windows\kafka-server-start.bat .\config\kraft-server.properties
 */
public class ConsumerMainClass {
	
	public static void main(String[] args) throws InterruptedException {

	    // Configurar o consumidor da mensagem Kafka
	    Properties propriedadesConsumer = new Properties();
	    propriedadesConsumer.put("bootstrap.servers", "localhost:9092"); // NOT 9093
	    propriedadesConsumer.put("group.id", "my-group");
	    propriedadesConsumer.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
	    propriedadesConsumer.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
	    propriedadesConsumer.put("enable.metrics.push", "false"); // Disable telemetry push
	    propriedadesConsumer.put("auto.offset.reset", "earliest"); // start from earliest if no offsets

	    // Criar consumidor Kafka
	    KafkaConsumer<String, String> consumidorKafka = new KafkaConsumer<>(propriedadesConsumer);

	    // Se inscrever no tópico
	    String topico = "Mensagens_de_teste";
	    consumidorKafka.subscribe(Collections.singletonList(topico));

	    System.out.println("Waiting for coordinator...");

	    // --- Wait for coordinator to be ready (max 15 seconds) ---
	    long timeoutMs = 15000; // 15 seconds max wait
	    long startTime = System.currentTimeMillis();
	    boolean coordinatorReady = false;
	    
	    ConsumerRecords<String, String> registrosKafka;

	    while (!coordinatorReady && System.currentTimeMillis() - startTime < timeoutMs) {
	        try {
	        	Thread.sleep(1000);
	            coordinatorReady = true; // Poll succeeded, coordinator is ready
	        } catch (org.apache.kafka.common.errors.CoordinatorNotAvailableException e) {
	            System.out.println("Coordinator not ready yet, retrying...");
	            Thread.sleep(1000);
	        }
	    }

	    if (!coordinatorReady) {
	        System.out.println("Timeout waiting for coordinator. Check broker and bootstrap.servers.");
	    } else {
	        System.out.println("Coordinator ready. Starting message consumption...");
	    }

	    // Loop principal
	    boolean running = true;

	    while (running) {
	        try {
	            registrosKafka = consumidorKafka.poll(Duration.ofMillis(100));
	            for (ConsumerRecord<String, String> registro : registrosKafka) {
	            	// Coloquei syserr só para dar destaque à mensagem que foi enviada
	                System.err.println("Received message: Key = " + registro.key() + ", Value = " + registro.value() +
	                        ", Partition = " + registro.partition() + ", Offset = " + registro.offset()); 

	                if (registro.value().equalsIgnoreCase("fechar")) {
	                    running = false;
	                    break;
	                }
	            }
	        } catch (org.apache.kafka.common.errors.CoordinatorNotAvailableException e) {
	            System.out.println("Coordinator lost temporarily, retrying...");
	            Thread.sleep(1000);
	        }
	    }

	    consumidorKafka.close();
	    System.out.println("Consumer closed.");
	}

}
