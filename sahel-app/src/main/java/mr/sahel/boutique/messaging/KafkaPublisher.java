package mr.sahel.boutique.messaging;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import mr.sahel.boutique.commande.OrderPlaced;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.logging.Logger;

/**
 * Producteur Kafka : écrit OrderPlaced dans le topic "sahel.orders".
 * La CLÉ du message est l'identifiant de commande : tous les événements
 * d'une même commande vont dans la même partition, donc restent ordonnés.
 */
@ApplicationScoped
public class KafkaPublisher {

    public static final String TOPIC = "sahel.orders";
    private static final Logger LOG = Logger.getLogger(KafkaPublisher.class.getName());

    private KafkaProducer<String, String> producer;

    @PostConstruct
    void init() {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.ACKS_CONFIG, "all");                 // attendre toutes les répliques
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");  // pas de doublon en cas de nouvel essai
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "3000");        // ne pas bloquer si Kafka est arrêté
        // Sérialiseurs passés en instances : évite les problèmes de class loader de WildFly
        producer = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer());
        LOG.info("[KAFKA] Producteur prêt (bootstrap=" + bootstrap + ")");
    }

    public void publier(OrderPlaced evt) {
        try {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC, evt.orderId(), Json.versJson(evt));
            producer.send(record, (meta, ex) -> {
                if (ex != null) {
                    LOG.warning("    [KAFKA] Échec d'envoi de " + evt.orderId() + " : " + ex.getMessage());
                } else {
                    LOG.info("    [KAFKA] OrderPlaced " + evt.orderId() + " écrit dans " + TOPIC
                            + " partition=" + meta.partition() + " offset=" + meta.offset());
                }
            });
        } catch (Exception e) {
            // Kafka indisponible : la commande et JMS continuent de fonctionner
            LOG.warning("    [KAFKA] Indisponible (" + e.getMessage() + ") - démarrez-le avec docker compose up -d");
        }
    }

    @PreDestroy
    void fermer() {
        if (producer != null) {
            producer.close();
        }
    }
}
