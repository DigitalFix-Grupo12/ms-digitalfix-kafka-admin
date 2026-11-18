package cl.duoc.digitalfix.kafkaadmin.controller;

/** Identidad propagada por el BFF (ya valido el JWT y el rol Admin). */
final class AdminHeaders {

    static final String USER = "X-User-Name";
    static final String UNKNOWN = "desconocido";

    private AdminHeaders() {}
}
