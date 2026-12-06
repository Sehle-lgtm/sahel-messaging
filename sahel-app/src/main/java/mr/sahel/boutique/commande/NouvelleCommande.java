package mr.sahel.boutique.commande;

import java.util.List;

/** Corps JSON reçu par POST /api/commandes. */
public record NouvelleCommande(String client, List<LigneCommande> lignes) {
}
