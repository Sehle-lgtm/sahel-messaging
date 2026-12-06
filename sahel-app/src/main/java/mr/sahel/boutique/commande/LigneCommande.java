package mr.sahel.boutique.commande;

import java.math.BigDecimal;

/** Une ligne de commande : un produit, une quantité, un prix unitaire. */
public record LigneCommande(String produit, int quantite, BigDecimal prixUnitaire) {

    public BigDecimal sousTotal() {
        return prixUnitaire.multiply(BigDecimal.valueOf(quantite));
    }
}
