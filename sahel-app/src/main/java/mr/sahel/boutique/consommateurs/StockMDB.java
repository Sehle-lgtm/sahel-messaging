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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * Abonné n°1 au SUJET OrderPlaced : met à jour le stock.
 * Consommateur IDEMPOTENT : si le même message arrive deux fois
 * (garantie "au moins une fois"), le stock n'est décrémenté qu'une seule fois.
 */
@MessageDriven(activationConfig = {
        @ActivationConfigProperty(propertyName = "destinationLookup", propertyValue = Destinations.TOPIC_ORDER_PLACED),
        @ActivationConfigProperty(propertyName = "destinationType", propertyValue = "jakarta.jms.Topic")
})
public class StockMDB implements MessageListener {

    private static final Logger LOG = Logger.getLogger(StockMDB.class.getName());

    /** Dans le vrai projet : une table "evenements_traites" en base (JPA). */
    private static final Set<String> DEJA_TRAITES = ConcurrentHashMap.newKeySet();

    @Override
    public void onMessage(Message message) {
        try {
            OrderPlaced evt = Json.depuisJson(((TextMessage) message).getText());
            if (!DEJA_TRAITES.add(evt.orderId())) {
                LOG.info("<<< [STOCK] " + evt.orderId() + " déjà traité : doublon ignoré (idempotence)");
                return;
            }
            evt.lignes().forEach(l ->
                    LOG.info("<<< [STOCK] " + evt.orderId() + " : stock de '" + l.produit() + "' -" + l.quantite()));
        } catch (JMSException e) {
            throw new IllegalStateException(e);
        }
    }
}
