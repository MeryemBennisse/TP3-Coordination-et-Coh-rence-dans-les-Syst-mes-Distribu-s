package distributed;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

public class ReplicaServer {
    private final String nom;
    private final Connection conn;
    int lamportClock = 0;

    public ReplicaServer(String nom, Connection conn) {
        this.nom = nom;
        this.conn = conn;
    }

    public String getNom() {
        return nom;
    }

    public int incrementClock() {
        return ++lamportClock;
    }

    public void receiveEvent(int remoteClock) {
        lamportClock = Math.max(lamportClock, remoteClock) + 1;
    }

    public void appliquer(MiseAJour m) throws SQLException {
        PreparedStatement st = conn.prepareStatement("UPDATE user_profile SET email=?, version=? WHERE id=1");
        st.setString(1, m.email);
        st.setInt(2, m.version);
        st.executeUpdate();
    }

    public String lire() throws SQLException {
        return DatabaseClient.lire(conn);
    }

    public static class MiseAJour {
        public final String email;
        public final int version;
        public final int horloge;
        public final String serveur;

        public MiseAJour(String email, int version, int horloge, String serveur) {
            this.email = email;
            this.version = version;
            this.horloge = horloge;
            this.serveur = serveur;
        }
    }
}
