# Delostrate

Delostrate is a system that sits right between databases and distributed systems protocols (like Raft or Hermes).

Now, the biggest issue with distributed systems is that different use cases often require different protocols and approaches to ensure data reliability. Usually, multiple servers are involved, and the data is replicated across them so that no data is lost even if one of the servers fails. However, managing the logs and moving the entire dataset from one log to another whenever the underlying protocol changes can become a huge and inefficient task.

This is where the idea of Delos comes in. Instead of having every distributed systems protocol manage its own logs and storage, we have a separate platform responsible for handling all the reads, writes, and log storage. The distributed systems protocol sits right on top of this platform and makes the necessary decisions, while the platform takes care of the underlying log management and storage operations.

Meta published a research paper on this system called **Delos**, and this project is an attempt to implement the ideas presented in that research paper using Go, with [NitrogenDB](https://github.com/varadbendale/NitrogenDB) as the underlying OLTP database.

## How to Run

Requires Go 1.27.5+.

```bash
cd src
go run .
```

Example commands:
```
create users id INT PRIMARY KEY; name VARCHAR(20)
insert users 1 alice
update users 1 bob
read users 1
delete users 1 bob
snapshot
crash
quit
```

Data is stored in `src/data/`. Delete it to start fresh.

## References

Balakrishnan, M., et al. *Virtual Consensus in Delos.* OSDI 2020.
