package edu.udla.isw.agrotech;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.main.Main;
import org.sqlite.SQLiteDataSource;
import java.util.*;

public class App {
    public static void main(String[] args) throws Exception {

        // Configuración del DataSource SQLite
        SQLiteDataSource ds = new SQLiteDataSource();
        ds.setUrl("jdbc:sqlite:./database/agrotech.db");

        // Inicializar Camel Main
        Main main = new Main();
        main.bind("dataSource", ds);
        main.bind("servicioAnalitica", new ServicioAnalitica());

        // Configurar las rutas
        main.configure().addRoutesBuilder(new RouteBuilder() {
            @Override
            public void configure() throws Exception {

                // 🧱 1️⃣ Crear tabla si no existe
                from("direct:init")
                    .setBody(constant("""
                        CREATE TABLE IF NOT EXISTS lecturas (
                          id_sensor TEXT,
                          fecha TEXT,
                          humedad REAL,
                          temperatura REAL
                        );
                    """))
                    .to("jdbc:dataSource")
                    .log("[INIT] Tabla lecturas lista.")
                    .to("direct:procesarCSV");

                // 📂 2️⃣ Procesar archivo CSV → JSON → insertar en BD
                from("direct:procesarCSV")
                    .routeId("file-transfer")
                    .setBody().simple("resource:file:./sensdata/sensores.csv")
                    .convertBodyTo(String.class)
                    .log("[FILE] CSV leído correctamente.")
                    .process(exchange -> {
                        String csv = exchange.getIn().getBody(String.class);
                        List<Map<String, Object>> registros = new ArrayList<>();
                        String[] lineas = csv.split("\\R");
                        for (int i = 1; i < lineas.length; i++) { // saltar encabezado
                            String linea = lineas[i].trim();
                            if (linea.isEmpty()) continue;
                            String[] p = linea.split(",", -1);
                            Map<String, Object> fila = new LinkedHashMap<>();
                            fila.put("id_sensor", p[0]);
                            fila.put("fecha", p[1]);
                            fila.put("humedad", Double.parseDouble(p[2]));
                            fila.put("temperatura", Double.parseDouble(p[3]));
                            registros.add(fila);
                        }
                        exchange.getIn().setBody(registros);
                    })
                    .marshal().json()
                    .to("file:./agroanalyzer?fileName=lecturas.json")
                    .log("[FILE] JSON generado en ./agroanalyzer/lecturas.json")
                    .unmarshal().json(List.class)
                    .split(body())
                        .setHeader("id_sensor", simple("${body[id_sensor]}"))
                        .setHeader("fecha", simple("${body[fecha]}"))
                        .setHeader("humedad", simple("${body[humedad]}"))
                        .setHeader("temperatura", simple("${body[temperatura]}"))
                        .to("sql:INSERT INTO lecturas(id_sensor,fecha,humedad,temperatura) VALUES (:#id_sensor, :#fecha, :#humedad, :#temperatura)")
                        .log("[DB] Insert ${header.id_sensor} ${header.fecha} H=${header.humedad} T=${header.temperatura}")
                    .end()
                    .to("direct:verificar");

                // 🔍 3️⃣ Verificar registros
                from("direct:verificar")
                    .to("sql:SELECT COUNT(*) AS total FROM lecturas")
                    .process(exchange -> {
                        var lista = (List<Map<String, Object>>) exchange.getIn().getBody();
                        if (!lista.isEmpty()) {
                            var total = lista.get(0).get("total");
                            exchange.getMessage().setBody("[VERIFICAR] Total registros en BD: " + total);
                        } else {
                            exchange.getMessage().setBody("[VERIFICAR] Sin registros en la BD");
                        }
                    })
                    .log("${body}")
                    .to("direct:fin");

                // 🚪 4️⃣ Cerrar aplicación
                from("direct:fin")
                    .process(exchange -> {
                        System.out.println("\n✅ Proceso completado correctamente. Cerrando aplicación...");
                        System.exit(0);
                    });
            }
        });

        // 🚀 Iniciar aplicación y ejecutar el flujo
        main.start();
        main.getCamelContext().createProducerTemplate().sendBody("direct:init", null);
    }
}
