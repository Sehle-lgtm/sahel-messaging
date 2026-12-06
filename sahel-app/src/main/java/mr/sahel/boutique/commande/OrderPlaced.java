package mr.sahel.boutique.commande;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Événement publié quand une commande est enregistrée.
 * C'est un FAIT passé ("une commande a été passée"), pas un ordre :
 * le producteur ne sait pas qui va le consommer.
 */
public record OrderPlaced(
        String orderId,
        String client,
        List<LigneCommande> lignes,
        BigDecimal total,
        Instant dateCommande) {
}
