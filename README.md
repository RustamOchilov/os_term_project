# SOC 3010 Operating Systems, Term Project

**Team 13**

| Member | Student ID | Role |
|---|---|---|
| Rustamjon Ochilov | U2410173 | Team leader |
| Fazliddin Paritdinov | U2410188 | Member |

## Components and owners

| Component | Owner |
|---|---|
| Protocol and client | Fazliddin Paritdinov |
| Scheduler and policy | Rustamjon Ochilov |
| Worker and limits | Fazliddin Paritdinov |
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
