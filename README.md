# SOC 3010 Operating Systems, Term Project

**Team 13**

**Team leader:** U2410173 Rustamjon Ochilov

## Components and owners

Team 13 has one member, who declares and owns all five components.

| Component | Owner |
|---|---|
| Protocol and client | Rustamjon Ochilov |
| Scheduler and policy | Rustamjon Ochilov |
| Worker and limits | Rustamjon Ochilov |
| Durability and recovery | Rustamjon Ochilov |
| Operations and report | Rustamjon Ochilov |

## Build and run

```
make
./server 5000
./worker <server-ip> 5000 [K]
./client <server-ip> 5000 submit "<command>" <timeout> [priority]
./client <server-ip> 5000 status|cancel|fetch <id>
```

## Tests

On Ubuntu, from the repository root:

```
bash tests/rows.sh
```

It runs rows 1 to 13 of the project description and prints PASS or FAIL for each check.
