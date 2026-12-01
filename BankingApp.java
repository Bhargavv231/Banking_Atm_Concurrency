import java.lang.management.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class BankingApp {

    // ---------- Account: shared resource ----------
    static class Account {
        final int id;
        private long balance;                       // in rupees
        final ReentrantLock lock = new ReentrantLock();
        Account(int id, long balance) { this.id = id; this.balance = balance; }

        // UNSAFE (no synchronization) - read-modify-write is not atomic
        void unsafeDeposit(long amt) {
            long t = balance;
            Thread.yield();                         // widen the race window
            balance = t + amt;
        }
        boolean unsafeWithdraw(long amt) {
            if (balance >= amt) {                   // check
                Thread.yield();
                balance -= amt;                     // act
                return true;
            }
            return false;
        }
        // SAFE (mutual exclusion through a per-account lock)
        void deposit(long amt) {
            lock.lock();
            try { balance += amt; } finally { lock.unlock(); }
        }
        boolean withdraw(long amt) {
            lock.lock();
            try {
                if (balance < amt) return false;
                balance -= amt;
                return true;
            } finally { lock.unlock(); }
        }
        long balance() {
            lock.lock();
            try { return balance; } finally { lock.unlock(); }
        }
        long rawBalance() { return balance; }
        void withdrawNoLock(long amt) { balance -= amt; }   // caller holds the lock
        void depositNoLock(long amt)  { balance += amt; }   // caller holds the lock
    }

    // ---------- Bank: account registry + transactions ----------
    static class Bank {
        final Map<Integer, Account> accounts = new ConcurrentHashMap<>();
        final AtomicInteger txnCount = new AtomicInteger();
        void open(int id, long amt) { accounts.put(id, new Account(id, amt)); }
        Account get(int id) { return accounts.get(id); }
        long total() { long s = 0; for (Account a : accounts.values()) s += a.rawBalance(); return s; }

        // UNSAFE transfer: no locking at all
        void unsafeTransfer(int from, int to, long amt) {
            if (get(from).unsafeWithdraw(amt)) get(to).unsafeDeposit(amt);
        }
        // DEADLOCK-PRONE transfer: locks taken in argument order
        void deadlockProneTransfer(int from, int to, long amt) throws InterruptedException {
            Account a = get(from), b = get(to);
            a.lock.lock();
            try {
                Thread.sleep(100);                  // let the other thread grab its first lock
                b.lock.lock();
                try { if (a.rawBalance() >= amt) { a.withdrawNoLock(amt); b.depositNoLock(amt); } }
                finally { b.lock.unlock(); }
            } finally { a.lock.unlock(); }
        }
        // SAFE transfer: global lock ordering (lower id first) removes circular wait
        boolean transfer(int from, int to, long amt) {
            Account a = get(from), b = get(to);
            Account first = a.id < b.id ? a : b, second = a.id < b.id ? b : a;
            first.lock.lock();
            try {
                second.lock.lock();
                try {
                    if (a.rawBalance() < amt) return false;
                    a.withdrawNoLock(amt); b.depositNoLock(amt);
                    txnCount.incrementAndGet();
                    return true;
                } finally { second.lock.unlock(); }
            } finally { first.lock.unlock(); }
        }
    }

    // ---------- Test harness ----------
    static void runAll(int threads, Runnable task) throws Exception {
        Thread[] ts = new Thread[threads];
        for (int i = 0; i < threads; i++) { ts[i] = new Thread(task, "T" + i); ts[i].start(); }
        for (Thread t : ts) t.join();
    }

    public static void main(String[] args) throws Exception {
        // TEST 1: race condition on deposits
        Bank b1 = new Bank(); b1.open(1, 0);
        runAll(10, () -> { for (int i = 0; i < 1000; i++) b1.get(1).unsafeDeposit(1); });
        System.out.println("T1 UNSAFE deposits : expected=10000 actual=" + b1.get(1).rawBalance());
        Bank b2 = new Bank(); b2.open(1, 0);
        runAll(10, () -> { for (int i = 0; i < 1000; i++) b2.get(1).deposit(1); });
        System.out.println("T1 SAFE   deposits : expected=10000 actual=" + b2.get(1).balance());

        // TEST 2: overdraw (check-then-act race)
        Bank b3 = new Bank(); b3.open(1, 1000);
        AtomicInteger ok3 = new AtomicInteger();
        runAll(20, () -> { if (b3.get(1).unsafeWithdraw(100)) ok3.incrementAndGet(); });
        System.out.println("T2 UNSAFE withdraw : successes=" + ok3 + " (max 10) final=" + b3.get(1).rawBalance());
        Bank b4 = new Bank(); b4.open(1, 1000);
        AtomicInteger ok4 = new AtomicInteger();
        runAll(20, () -> { if (b4.get(1).withdraw(100)) ok4.incrementAndGet(); });
        System.out.println("T2 SAFE   withdraw : successes=" + ok4 + " (max 10) final=" + b4.get(1).balance());

        // TEST 3: inconsistent total during random transfers
        Bank b5 = new Bank(); for (int i = 1; i <= 4; i++) b5.open(i, 10000);
        runAll(8, () -> { Random r = new Random();
            for (int i = 0; i < 2000; i++) b5.unsafeTransfer(1 + r.nextInt(4), 1 + r.nextInt(4), 1 + r.nextInt(50)); });
        System.out.println("T3 UNSAFE transfers: total before=40000 after=" + b5.total());
        Bank b6 = new Bank(); for (int i = 1; i <= 4; i++) b6.open(i, 10000);
        runAll(8, () -> { Random r = new Random();
            for (int i = 0; i < 2000; i++) b6.transfer(1 + r.nextInt(4), 1 + r.nextInt(4), 1 + r.nextInt(50)); });
        System.out.println("T3 SAFE   transfers: total before=40000 after=" + b6.total() + " committed=" + b6.txnCount);

        // TEST 4: deadlock (A->B and B->A), detected with ThreadMXBean
        Bank b7 = new Bank(); b7.open(1, 5000); b7.open(2, 5000);
        Thread d1 = new Thread(() -> { try { b7.deadlockProneTransfer(1, 2, 100); } catch (InterruptedException e) {} }, "ATM-1");
        Thread d2 = new Thread(() -> { try { b7.deadlockProneTransfer(2, 1, 200); } catch (InterruptedException e) {} }, "Online-2");
        d1.setDaemon(true); d2.setDaemon(true); d1.start(); d2.start();
        d1.join(1500); d2.join(1500);
        long[] dl = ManagementFactory.getThreadMXBean().findDeadlockedThreads();
        System.out.println("T4 DEADLOCK-PRONE  : deadlocked threads detected=" + (dl == null ? 0 : dl.length));
        Bank b8 = new Bank(); b8.open(1, 5000); b8.open(2, 5000);
        Thread s1 = new Thread(() -> b8.transfer(1, 2, 100)), s2 = new Thread(() -> b8.transfer(2, 1, 200));
        s1.start(); s2.start(); s1.join(1500); s2.join(1500);
        System.out.println("T4 ORDERED LOCKS   : finished=" + (!s1.isAlive() && !s2.isAlive())
                + " balances=" + b8.get(1).balance() + "," + b8.get(2).balance());

        // TEST 5: full simulation - 5 ATMs + 5 online users with a thread pool
        Bank bank = new Bank(); for (int i = 1; i <= 5; i++) bank.open(i, 20000);
        ExecutorService pool = Executors.newFixedThreadPool(10);
        List<Callable<Void>> jobs = new ArrayList<>();
        for (int u = 0; u < 10; u++) {
            final String ch = u < 5 ? "ATM" : "ONLINE";
            jobs.add(() -> { Random r = new Random();
                for (int i = 0; i < 500; i++) {
                    int a = 1 + r.nextInt(5), c = 1 + r.nextInt(5); long amt = 1 + r.nextInt(100);
                    switch (r.nextInt(4)) {
                        case 0 -> bank.get(a).deposit(amt);
                        case 1 -> bank.get(a).withdraw(amt);
                        case 2 -> bank.get(a).balance();
                        default -> bank.transfer(a, c, amt);
                    } }
                return null; });
        }
        pool.invokeAll(jobs); pool.shutdown();
        System.out.println("T5 SIMULATION      : 10 channels done, no negative balance="
                + bank.accounts.values().stream().allMatch(a -> a.balance() >= 0));
    }
}
