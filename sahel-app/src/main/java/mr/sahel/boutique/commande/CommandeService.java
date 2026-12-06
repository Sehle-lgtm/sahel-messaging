package mr.sahel.boutique.commande;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import mr.sahel.boutique.messaging.JmsPublisher;
import mr.sahel.boutique.messaging.KafkaPublisher;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.logging.Logger;

/**
 * Service métier de la commande.
 *
 * Dans votre vraie Boutique Sahel, c'est ici qu'on fait em.persist(commande) (JPA).
 * Ensuite, au lieu d'appeler directement le stock, la notification et la facturation,
 * on PUBLIE un événement OrderPlaced et on rend la main tout de suite.
 */
@ApplicationScoped
public class CommandeService {

    private static final Logger LOG = Logger.getLogger(CommandeService.class.getName());

    @Inject
    JmsPublisher jms;

    @Inject
    KafkaPublisher kafka;

    public OrderPlaced passerCommande(NouvelleCommande cmd) {
        // 1. Enregistrer la commande (simulé ici ; em.persist(...) dans le vrai projet)
        String id = "CMD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        BigDecimal total = cmd.lignes().stream()
                .map(LigneCommande::sousTotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        OrderPlaced evt = new OrderPlaced(id, cmd.client(), cmd.lignes(), total, Instant.now());
        LOG.info(">>> [COMMANDE] " + id + " enregistrée pour " + cmd.client() + " (total " + total + " MRU)");

        // 2. Publier l'événement : le producteur ne connaît PAS les consommateurs
        jms.publierSurSujet(evt);      // Topic  -> tous les abonnés (Stock + Notification)
        jms.envoyerDansFile(evt);      // Queue  -> un seul consommateur (Facturation)
        kafka.publier(evt);            // Kafka  -> journal persistant, relisible

        // 3. Répondre au client sans attendre les traitements
        return evt;
    }
}
