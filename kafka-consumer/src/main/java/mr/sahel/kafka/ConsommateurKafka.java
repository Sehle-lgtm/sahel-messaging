package mr.sahel.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Consommateur Kafka autonome (un "autre service" de la Boutique Sahel).
 *
 *   java -jar target/kafka-consumer.jar <groupe>
 *
 * - Deux terminaux avec le MÊME groupe  -> les partitions sont réparties (comme une file).
 * - Deux terminaux avec des groupes DIFFÉRENTS -> chacun reçoit tout (comme un sujet).
 * - Un NOUVEAU groupe relit tout l'historique depuis l'offset 0 (rejeu).
 */
public class ConsommateurKafka {

    public static void main(String[] args) {
        String groupe = args.length > 0 ? args[0] : "service-analytique";
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");

        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, groupe);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");   // nouveau groupe : depuis le début
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");     // on valide l'offset APRÈS traitement

        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("sahel.orders"));
            System.out.println("=== Groupe '" + groupe + "' à l'écoute de sahel.orders (Ctrl+C pour arrêter) ===");

            while (true) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofSeconds(1))) {
                    System.out.printf("<<< [%s] partition=%d offset=%d clé=%s%n    %s%n",
                            groupe, r.partition(), r.offset(), r.key(), r.value());
                }
                consumer.commitSync();   // garantie "au moins une fois"
            }
        }
    }
}
