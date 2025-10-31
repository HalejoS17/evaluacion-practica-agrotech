package edu.udla.isw.agrotech;

import org.sqlite.SQLiteDataSource;
import java.sql.*;
import java.util.*;

public class ServicioAnalitica {
    private final SQLiteDataSource dataSource;

    public ServicioAnalitica() {
        dataSource = new SQLiteDataSource();
        dataSource.setUrl("jdbc:sqlite:./database/agrotech.db");
    }

    public Map<String, Object> getUltimoValor(String idSensor) {
        Map<String, Object> result = new HashMap<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(
                     "SELECT * FROM lecturas WHERE id_sensor = ? ORDER BY fecha DESC LIMIT 1")) {
            stmt.setString(1, idSensor);
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                result.put("id_sensor", rs.getString("id_sensor"));
                result.put("fecha", rs.getString("fecha"));
                result.put("humedad", rs.getDouble("humedad"));
                result.put("temperatura", rs.getDouble("temperatura"));
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }
        return result;
    }
}
