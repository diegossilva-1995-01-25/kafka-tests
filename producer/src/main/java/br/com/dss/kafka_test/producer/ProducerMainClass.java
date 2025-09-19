package br.com.dss.kafka_test.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * Digite isso no cmd em C:/kafka
 * .\bin\windows\kafka-server-start.bat .\config\kraft-server.properties
 */
public class ProducerMainClass {

    public static void main(String[] args) {

        // Configurações do producer Kafka
    	Properties producerProperties = new Properties();
    	producerProperties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    	producerProperties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    	producerProperties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    	producerProperties.put("enable.metrics.push", "false"); // Disable telemetry push

        // Criar produtor Kafka
        KafkaProducer<String, String> produtorKafka = new KafkaProducer<>(producerProperties);

        // Tópico e mensagem
        String topico = "Mensagens_de_teste";
        String chaveMensagem = "primeira_mensagem";
        // String valorMensagem = "Primeira mensagem com Kafka"; // Mensagem 1
        String valorMensagem = "fechar"; // Mensagem 2: esta fecha o consumer
        

        // Criar e enviar registro
        ProducerRecord<String, String> registro = new ProducerRecord<>(topico, chaveMensagem, valorMensagem);
        produtorKafka.send(registro);

        // Garantir que a mensagem foi enviada antes de fechar
        produtorKafka.flush();
        produtorKafka.close();

        // Feedback
        System.out.println("Mensagem enviada pelo Kafka para o tópico: " + topico);
    }
}
