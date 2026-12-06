package mr.sahel.boutique.api;

import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import mr.sahel.boutique.commande.CommandeService;
import mr.sahel.boutique.commande.NouvelleCommande;
import mr.sahel.boutique.commande.OrderPlaced;

/**
 * POST /api/commandes
 * Répond 202 Accepted : la commande est enregistrée, les traitements
 * (stock, notification, facturation) se feront de façon ASYNCHRONE.
 */
@Path("/commandes")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class CommandeResource {

    @Inject
    CommandeService service;

    @POST
    public Response passer(NouvelleCommande cmd) {
        if (cmd == null || cmd.client() == null || cmd.lignes() == null || cmd.lignes().isEmpty()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"erreur\":\"client et lignes sont obligatoires\"}").build();
        }
        OrderPlaced evt = service.passerCommande(cmd);
        return Response.accepted(evt).build();
    }
}
