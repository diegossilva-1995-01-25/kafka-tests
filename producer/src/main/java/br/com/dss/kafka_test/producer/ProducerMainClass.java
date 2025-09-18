package br.com.dss.kafka_test.producer;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Hello world!
 *
 */
public class ProducerMainClass {
	
    public static void main( String[] args ) {
    	
    	// Configurações de propriedades do producer de mensagens Apache Kafka
        Properties producerProperties = new Properties();
        
        producerProperties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093"); // Kafka broker address
        producerProperties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProperties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Aqui o Kafka Producer nasce
        KafkaProducer<String, String> produtorKafka = new KafkaProducer<>(producerProperties);
        
        // Criado mensagem e tópico
        String topico = "Mensagens de teste";
        String chaveMensagem = "primeira_mensagem";
        String valorMensagem = "Primeira mensagem enviada com Kafka e Java";
        
        ProducerRecord<String, String> registro = new ProducerRecord<>(topico, chaveMensagem, valorMensagem);
        
        // Mensagem é enviada aqui
        produtorKafka.send(registro);

        // Abriu? Agora feche.
        produtorKafka.close();
        
        // Feedback
        System.out.println("Mensagem enviada pelo Kafka");
        
    }
}
