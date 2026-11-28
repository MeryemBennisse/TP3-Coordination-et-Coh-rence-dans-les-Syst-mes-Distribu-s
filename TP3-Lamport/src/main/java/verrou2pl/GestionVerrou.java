package verrou2pl;

import java.util.concurrent.locks.ReentrantLock;

public class GestionVerrou {
    private final ReentrantLock verrou = new ReentrantLock();

    public void verrouiller(String transaction) {
        verrou.lock();
        System.out.println(transaction + " obtient le verrou.");
    }

    public void deverrouiller(String transaction) {
        System.out.println(transaction + " libère le verrou.");
        verrou.unlock();
    }
}
