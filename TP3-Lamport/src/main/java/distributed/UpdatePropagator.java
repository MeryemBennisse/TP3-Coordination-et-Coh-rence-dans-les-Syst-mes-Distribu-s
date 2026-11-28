package distributed;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Random;

public class UpdatePropagator extends Thread {
    private final Connection connA;
    private final Connection connB;
    private final int periode;
    private final int latenceMax;
    private volatile boolean actif = true;

    public UpdatePropagator(Connection connA, Connection connB, int periode, int latenceMax) {
        this.connA = connA;
        this.connB = connB;
        this.periode = periode;
        this.latenceMax = latenceMax;
    }

    public void arreter() throws InterruptedException {
        actif = false;
        interrupt();
        join();
    }

    @Override
    public void run() {
        while (actif) {
            try {
                Thread.sleep(periode); // propagation toutes les 5 sec (latence)
                if (latenceMax > 0) {
                    int latency = new Random().nextInt(latenceMax); // 0–3 sec
                    Thread.sleep(latency);
                }
                propagate();
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    private void propagate() throws Exception {
        System.out.println("Propagation vers B...");
        // copier la ligne de A vers B
        ResultSet rs = connA.createStatement()
                .executeQuery("SELECT * FROM user_profile WHERE id=1");
        if (rs.next()) {
            PreparedStatement st = connB.prepareStatement(
                    "UPDATE user_profile SET name=?, email=?, version=? WHERE id=1"
            );
            st.setString(1, rs.getString("name"));
            st.setString(2, rs.getString("email"));
            st.setInt(3, rs.getInt("version"));
            st.executeUpdate();
        }
    }
}
