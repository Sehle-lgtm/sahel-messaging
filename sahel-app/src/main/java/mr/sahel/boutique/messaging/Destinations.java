package mr.sahel.boutique.messaging;

import jakarta.ejb.Singleton;
import jakarta.ejb.Startup;
import jakarta.jms.JMSDestinationDefinition;
import jakarta.jms.JMSDestinationDefinitions;

/**
 * Déclare les destinations JMS dans le code : WildFly (ActiveMQ Artemis intégré)
 * les crée au déploiement. Aucune configuration manuelle du serveur n'est nécessaire,
 * il suffit de démarrer WildFly avec le profil "full" (standalone-full.xml).
 */
@JMSDestinationDefinitions({
        // SUJET (Topic) : publication / abonnement -> chaque abonné reçoit une copie
        @JMSDestinationDefinition(
                name = Destinations.TOPIC_ORDER_PLACED,
                interfaceName = "jakarta.jms.Topic",
                destinationName = "OrderPlacedTopic"),
        // FILE (Queue) : point à point -> chaque message est traité par UN seul consommateur
        @JMSDestinationDefinition(
                name = Destinations.QUEUE_FACTURATION,
                interfaceName = "jakarta.jms.Queue",
                destinationName = "FacturationQueue")
})
@Singleton
@Startup
public class Destinations {

    public static final String TOPIC_ORDER_PLACED = "java:/topic/SahelOrderPlaced";
    public static final String QUEUE_FACTURATION = "java:/queue/SahelFacturation";
}
