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
 * Abonné n°2 au SUJET OrderPlaced : envoie la confirmation au client.
 *
 * Démo de la garantie "au moins une fois" : si le client s'appelle "PANNE",
 * on simule une panne du service d'e-mail au premier essai. Le MDB lève une
 * exception -> la transaction est annulée -> le serveur RELIVRE le message.
 */
@MessageDriven(activationConfig = {
        @ActivationConfigProperty(propertyName = "destinationLookup", propertyValue = Destinations.TOPIC_ORDER_PLACED),
        @ActivationConfigProperty(propertyName = "destinationType", propertyValue = "jakarta.jms.Topic")
})
public class NotificationMDB implements MessageListener {

    private static final Logger LOG = Logger.getLogger(NotificationMDB.class.getName());

    @Override
    public void onMessage(Message message) {
        try {
            OrderPlaced evt = Json.depuisJson(((TextMessage) message).getText());
            int essai = message.getIntProperty("JMSXDeliveryCount");

            if ("PANNE".equalsIgnoreCase(evt.client()) && essai == 1) {
                LOG.warning("<<< [NOTIFICATION] " + evt.orderId() + " : serveur e-mail en panne (essai " + essai
                        + ") -> exception, le message sera relivré");
                throw new IllegalStateException("Panne simulée du service e-mail");
            }
            LOG.info("<<< [NOTIFICATION] " + evt.orderId() + " : e-mail de confirmation envoyé à " + evt.client()
                    + " (essai " + essai + ")");
        } catch (JMSException e) {
            throw new IllegalStateException(e);
        }
    }
}
