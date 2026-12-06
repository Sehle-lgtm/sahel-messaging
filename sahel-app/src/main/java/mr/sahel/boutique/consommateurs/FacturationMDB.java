package mr.sahel.boutique.consommateurs;

import jakarta.ejb.ActivationConfigProperty;
import jakarta.ejb.MessageDriven;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageListener;
import jakarta.jms.TextMessage;
import mr.sahel.boutique.commande.OrderPlaced;
import mr.sahel.boutique.messaging.Destinations;
import mr.sahel.boutique.messaging.Json;

import java.util.logging.Logger;

/**
 * Consommateur de la FILE Facturation.
 * Le serveur crée plusieurs instances de ce MDB (un "pool") qui se partagent
 * la file : chaque message n'est traité que par UNE instance (point à point).
 * Le nom du thread dans la console montre quelle instance a traité la facture.
 */
@MessageDriven(activationConfig = {
        @ActivationConfigProperty(propertyName = "destinationLookup", propertyValue = Destinations.QUEUE_FACTURATION),
        @ActivationConfigProperty(propertyName = "destinationType", propertyValue = "jakarta.jms.Queue"),
        @ActivationConfigProperty(propertyName = "maxSession", propertyValue = "3")
})
public class FacturationMDB implements MessageListener {

    private static final Logger LOG = Logger.getLogger(FacturationMDB.class.getName());

    @Override
    public void onMessage(Message message) {
        try {
            OrderPlaced evt = Json.depuisJson(((TextMessage) message).getText());
            LOG.info("<<< [FACTURATION] " + evt.orderId() + " : facture de " + evt.total()
                    + " MRU générée par " + Thread.currentThread().getName());
        } catch (JMSException e) {
            throw new IllegalStateException(e);
        }
    }
}
