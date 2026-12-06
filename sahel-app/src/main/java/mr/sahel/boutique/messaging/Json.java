package mr.sahel.boutique.messaging;

import jakarta.json.bind.Jsonb;
import jakarta.json.bind.JsonbBuilder;
import mr.sahel.boutique.commande.OrderPlaced;

/** Conversion de l'événement en JSON (JSON-B) et inversement. */
public final class Json {

    private static final Jsonb JSONB = JsonbBuilder.create();

    private Json() {
    }

    public static String versJson(OrderPlaced evt) {
        return JSONB.toJson(evt);
    }

    public static OrderPlaced depuisJson(String json) {
        return JSONB.fromJson(json, OrderPlaced.class);
    }
}
