import distributed.DatabaseClient;
import distributed.ReplicaServer;
import distributed.ReplicaServer.MiseAJour;
import distributed.UpdatePropagator;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class MainSimulation {
    static Connection connA;
    static Connection connB;
    static final Object lock = new Object();

    public static void main(String[] args) throws Exception {
        connA = DatabaseClient.connecter("replica_A");
        connB = DatabaseClient.connecter("replica_B");

        incoherenceRepliques();
        propagation();
        ordonnancement();
        latence();
        partition();
        conflitsEcriture();
        coherenceEventuelle();
    }

    public static void updateUserOnA() throws Exception {
        String sql = "UPDATE user_profile SET email=?, version=version+1 WHERE id=1";
        PreparedStatement st = connA.prepareStatement(sql);
        st.setString(1, "alice_new@mail.com");
        st.executeUpdate();
    }

    public static void readFromB() throws Exception {
        ResultSet rs = connB.createStatement().executeQuery(
                "SELECT * FROM user_profile WHERE id=1");
        while (rs.next()) {
            System.out.println("[B] Email répliqué : " + rs.getString("email"));
        }
    }

    public static void readFromA() throws Exception {
        ResultSet rs = connA.createStatement().executeQuery(
                "SELECT * FROM user_profile WHERE id=1");
        while (rs.next()) {
            System.out.println("[A] Email : " + rs.getString("email"));
        }
    }

    public static void ecrire(Connection conn, String email) throws Exception {
        PreparedStatement st = conn.prepareStatement(
                "UPDATE user_profile SET email=?, version=version+1 WHERE id=1");
        st.setString(1, email);
        st.executeUpdate();
    }

    private static void reinitialiser() throws Exception {
        DatabaseClient.reinitialiser(connA);
        DatabaseClient.reinitialiser(connB);
    }

    private static UpdatePropagator demarrerPropagation(int periode, int latenceMax) throws Exception {
        UpdatePropagator propagator = new UpdatePropagator(
                DatabaseClient.connecter("replica_A"), DatabaseClient.connecter("replica_B"), periode, latenceMax);
        propagator.start();
        return propagator;
    }

    private static void incoherenceRepliques() throws Exception {
        System.out.println("\n===== 3.1 Incohérence des répliques =====");
        reinitialiser();
        updateUserOnA();
        readFromA();
        readFromB();
    }

    private static void propagation() throws Exception {
        System.out.println("\n===== 3.2 Problème de propagation =====");
        reinitialiser();
        UpdatePropagator propagator = demarrerPropagation(5000, 0);
        ecrire(connA, "alice_v2@mail.com");
        System.out.println("Avant propagation :");
        readFromA();
        readFromB();
        Thread.sleep(6000);
        System.out.println("Après propagation :");
        readFromB();
        propagator.arreter();
    }

    private static void ordonnancement() throws Exception {
        System.out.println("\n===== 3.3 Ordonnancement des opérations =====");
        reinitialiser();
        ReplicaServer a = new ReplicaServer("A", connA);
        ReplicaServer b = new ReplicaServer("B", connB);

        MiseAJour maj1 = new MiseAJour("maj1@mail.com", 2, a.incrementClock(), "A");
        MiseAJour maj2 = new MiseAJour("maj2@mail.com", 2, b.incrementClock(), "B");
        System.out.println("A effectue Mise à jour 1 -> version = 2 (horloge " + maj1.horloge + ")");
        System.out.println("B effectue Mise à jour 2 -> version = 2 (horloge " + maj2.horloge + ")");

        a.appliquer(maj1);
        b.appliquer(maj2);
        a.appliquer(maj2);
        b.appliquer(maj1);
        System.out.println("Sans horloge logique (ordre d'arrivée) :");
        System.out.println("[A] " + a.lire());
        System.out.println("[B] " + b.lire());

        reinitialiser();
        a.receiveEvent(maj2.horloge);
        b.receiveEvent(maj1.horloge);
        List<MiseAJour> journal = new ArrayList<>(List.of(maj2, maj1));
        journal.sort(Comparator.comparingInt((MiseAJour m) -> m.horloge).thenComparing(m -> m.serveur));
        for (MiseAJour m : journal) {
            a.appliquer(m);
            b.appliquer(m);
        }
        System.out.println("Avec horloge de Lamport (événement le plus ancien d'abord) :");
        System.out.println("[A] " + a.lire());
        System.out.println("[B] " + b.lire());
    }

    private static void latence() throws Exception {
        System.out.println("\n===== 3.4 Latence réseau =====");
        reinitialiser();
        UpdatePropagator propagator = demarrerPropagation(500, 3000);
        for (int i = 2; i <= 6; i++) {
            ecrire(connA, "alice_v" + i + "@mail.com");
            Thread.sleep(700);
            System.out.println("[A] " + DatabaseClient.lire(connA) + " | [B] " + DatabaseClient.lire(connB));
        }
        propagator.arreter();
    }

    private static void partition() throws Exception {
        System.out.println("\n===== 3.5 Pannes et partitions =====");
        reinitialiser();
        UpdatePropagator propagator = demarrerPropagation(1000, 0);
        ecrire(connA, "alice_v2@mail.com");
        Thread.sleep(1500);
        System.out.println("Avant la partition :");
        System.out.println("[A] " + DatabaseClient.lire(connA) + " | [B] " + DatabaseClient.lire(connB));

        propagator.arreter();
        System.out.println("Partition : la propagation est arrêtée");
        ecrire(connA, "alice_A1@mail.com");
        ecrire(connA, "alice_A2@mail.com");
        ecrire(connB, "alice_B1@mail.com");
        System.out.println("Pendant la partition :");
        System.out.println("[A] " + DatabaseClient.lire(connA) + " | [B] " + DatabaseClient.lire(connB));

        System.out.println("Reconnexion : la propagation reprend");
        propagator = demarrerPropagation(1000, 0);
        Thread.sleep(1500);
        propagator.arreter();
        System.out.println("Après la reconnexion :");
        System.out.println("[A] " + DatabaseClient.lire(connA) + " | [B] " + DatabaseClient.lire(connB));
    }

    private static void conflitsEcriture() throws Exception {
        System.out.println("\n===== 3.6 Conflits d'écriture =====");
        DatabaseClient.reinitialiser(connA);
        Thread t1 = new Thread(() -> updateEmail("email1@mail.com"));
        Thread t2 = new Thread(() -> updateEmail("email2@mail.com"));
        t1.start();
        t2.start();
        t1.join();
        t2.join();
        System.out.println("Sans verrou : [A] " + DatabaseClient.lire(connA));

        DatabaseClient.reinitialiser(connA);
        t1 = new Thread(() -> updateEmailForUpdate("email1@mail.com"));
        t2 = new Thread(() -> updateEmailForUpdate("email2@mail.com"));
        t1.start();
        t2.start();
        t1.join();
        t2.join();
        System.out.println("Avec verrou SQL (SELECT ... FOR UPDATE) : [A] " + DatabaseClient.lire(connA));

        DatabaseClient.reinitialiser(connA);
        t1 = new Thread(() -> {
            synchronized (lock) {
                updateEmail("email1@mail.com");
            }
        });
        t2 = new Thread(() -> {
            synchronized (lock) {
                updateEmail("email2@mail.com");
            }
        });
        t1.start();
        t2.start();
        t1.join();
        t2.join();
        System.out.println("Avec verrou Java (synchronized) : [A] " + DatabaseClient.lire(connA));
    }

    private static void updateEmail(String email) {
        try (Connection conn = DatabaseClient.connecter("replica_A")) {
            ResultSet rs = conn.createStatement().executeQuery("SELECT version FROM user_profile WHERE id=1");
            rs.next();
            int version = rs.getInt("version");
            Thread.sleep(200);
            PreparedStatement st = conn.prepareStatement("UPDATE user_profile SET email=?, version=? WHERE id=1");
            st.setString(1, email);
            st.setInt(2, version + 1);
            st.executeUpdate();
            System.out.println("Écriture de " + email + " avec version = " + (version + 1));
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void updateEmailForUpdate(String email) {
        try (Connection conn = DatabaseClient.connecter("replica_A")) {
            conn.setAutoCommit(false);
            ResultSet rs = conn.createStatement().executeQuery(
                    "SELECT version FROM user_profile WHERE id=1 FOR UPDATE");
            rs.next();
            int version = rs.getInt("version");
            Thread.sleep(200);
            PreparedStatement st = conn.prepareStatement("UPDATE user_profile SET email=?, version=? WHERE id=1");
            st.setString(1, email);
            st.setInt(2, version + 1);
            st.executeUpdate();
            conn.commit();
            System.out.println("Écriture de " + email + " avec version = " + (version + 1));
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void coherenceEventuelle() throws Exception {
        System.out.println("\n===== 3.7 Cohérence éventuelle =====");
        reinitialiser();
        UpdatePropagator propagator = demarrerPropagation(5000, 3000);
        ecrire(connA, "alice_finale@mail.com");
        long debut = System.currentTimeMillis();
        System.out.println("Lecture immédiate sur B :");
        readFromB();
        while (!DatabaseClient.lireEmail(connB).equals("alice_finale@mail.com")) {
            Thread.sleep(100);
        }
        long delai = System.currentTimeMillis() - debut;
        System.out.println("Lecture sur B après la propagation :");
        readFromB();
        System.out.println("Délai de convergence : " + delai + " ms");
        propagator.arreter();
    }
}
