# Multithreaded Banking / ATM Concurrency Demo

This Java console program demonstrates race conditions, synchronization, and deadlock in a small banking example. It includes intentionally unsafe operations for comparison with safer versions protected by `ReentrantLock`.

## Requirements

- Java Development Kit (JDK) 14 or newer (Java 17 or newer is recommended)
- Windows, macOS, or Linux terminal

## Compile and run

Open a terminal in this folder and run:

```bash
javac BankingApp.java
java BankingApp
```

The program runs five demonstrations. Some output values from unsafe concurrent operations can vary from run to run because thread scheduling is not fixed.

## What it demonstrates

1. **Race condition:** compares concurrent deposits with and without a lock.
2. **Check-then-act race:** compares concurrent withdrawals and shows why checking and subtracting must be protected together.
3. **Transfer consistency:** compares transfers without locks to transfers that acquire account locks in a consistent ID order.
4. **Deadlock:** starts transfers in opposite directions to illustrate circular waiting, then repeats with ordered locks.
5. **Concurrent simulation:** runs ten client tasks against five shared accounts using a thread pool and checks that balances are not negative.

## Important note

The unsafe methods are deliberately included to demonstrate bugs. They must not be used for real financial transactions. This is a classroom simulation only: it has no login, persistent storage, network service, or security controls.

See [Banking_ATM_Concurrency_Report.docx](Banking_ATM_Concurrency_Report.docx) for the design, Java choice, explanation, advantages, limitations, and validation plan.
