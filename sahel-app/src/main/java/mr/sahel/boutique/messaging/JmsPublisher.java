package mr.sahel.boutique.messaging;

import jakarta.annotation.Resource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.jms.JMSContext;
import jakarta.jms.Queue;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import mr.sahel.boutique.commande.OrderPlaced;

import java.util.logging.Logger;

/** Producteur Jakarta Messaging (JMS 3.1, API simplifiée JMSContext). */
@ApplicationScoped
public class JmsPublisher {

    private static final Logger LOG = Logger.getLogger(JmsPublisher.class.getName());

    @Inject
    JMSContext context;               // fourni par le serveur (fabrique de connexion par défaut)

    @Resource(lookup = Destinations.TOPIC_ORDER_PLACED)
    Topic orderPlacedTopic;

    @Resource(lookup = Destinations.QUEUE_FACTURATION)
    Queue facturationQueue;

    public void publierSurSujet(OrderPlaced evt) {
        context.createProducer().send(orderPlacedTopic, message(evt));
        LOG.info("    [JMS] OrderPlaced " + evt.orderId() + " publié sur le SUJET OrderPlacedTopic");
    }

    public void envoyerDansFile(OrderPlaced evt) {
        context.createProducer().send(facturationQueue, message(evt));
        LOG.info("    [JMS] OrderPlaced " + evt.orderId() + " envoyé dans la FILE FacturationQueue");
    }

    private TextMessage message(OrderPlaced evt) {
        TextMessage msg = context.createTextMessage(Json.versJson(evt));
        try {
            msg.setStringProperty("type", "OrderPlaced");   // propriété utilisable par un sélecteur
        } catch (jakarta.jms.JMSException e) {
            throw new IllegalStateException(e);
        }
        return msg;
    }
}
