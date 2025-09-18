package br.com.dss.kafka_test.consumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Hello world!
 *
 */
public class ConsumerMainClass {
	
    public static void main( String[] args ) {
    	
    	// Configurar o consumidor da mensagem Kafka, a nível de parâmetro
        Properties propriedadesConsumer = new Properties();
        propriedadesConsumer.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093");
        propriedadesConsumer.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        propriedadesConsumer.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        propriedadesConsumer.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "my_consumer_group"); // Consumer group ID
        propriedadesConsumer.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // Start reading from the beginning

        // Criar consumidor Kafka
        KafkaConsumer<String, String> consumidorKafka = new KafkaConsumer<>(propriedadesConsumer);

        // Se inscrever no tópico (é imprescindível que tenha o mesmo nome do tópico do producer)
        String topico = "Mensagens de teste";
        consumidorKafka.subscribe(Collections.singletonList(topico));

        // Em tempo real e a todo momento fica escutando as mensagem neste broadcast
        while (true) {
            ConsumerRecords<String, String> registrosKafka = consumidorKafka.poll(Duration.ofMillis(100)); // Poll every 100ms
            for (ConsumerRecord<String, String> registro : registrosKafka) {
                System.out.println("Received message: Key = " + registro.key() + ", Value = " + registro.value() +
                                   ", Partition = " + registro.partition() + ", Offset = " + registro.offset());
                
                if(registro.value().equals("fechar") || registro.value().equals("Fechar")) {
                	consumidorKafka.close();
                	return;
                }
                
            }
            
        }
        // Em tempo real costuma ter um mecanismo pra fechar este consumer
        
    }
}
