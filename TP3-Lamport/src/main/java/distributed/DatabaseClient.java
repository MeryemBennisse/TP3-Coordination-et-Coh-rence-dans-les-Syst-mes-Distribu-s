package distributed;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;

public class DatabaseClient {
    private static final String URL = "jdbc:mysql://localhost:3306/";
    private static final String OPTIONS = "?allowPublicKeyRetrieval=true&useSSL=false";
    private static final String USER = "tp3";
    private static final String PASSWORD = "tp3";

    public static Connection connecter(String base) throws SQLException {
        return DriverManager.getConnection(URL + base + OPTIONS, USER, PASSWORD);
    }

    public static void reinitialiser(Connection conn) throws SQLException {
        conn.createStatement().executeUpdate("DELETE FROM user_profile");
        conn.createStatement().executeUpdate(
                "INSERT INTO user_profile(id, name, email, version) VALUES (1, 'Alice', 'alice@mail.com', 1)");
    }

    public static String lireEmail(Connection conn) throws SQLException {
        ResultSet rs = conn.createStatement().executeQuery("SELECT * FROM user_profile WHERE id=1");
        rs.next();
        return rs.getString("email");
    }

    public static String lire(Connection conn) throws SQLException {
        ResultSet rs = conn.createStatement().executeQuery("SELECT * FROM user_profile WHERE id=1");
        rs.next();
        return rs.getString("email") + " (version " + rs.getInt("version") + ")";
    }
}
