---
name: e2e
description: Run the kafka-timebridge end-to-end tests. Use when the user asks to run e2e tests, integration tests, or wants to validate the full message lifecycle against a real Kafka broker.
argument-hint: "[memory|mongodb|couchbase]"
allowed-tools: Bash
---

Run the kafka-timebridge e2e tests on the backend `$ARGUMENTS` names (default `memory`; `all` for the three, one after the other, as they share ports):

```sh
make e2e BACKEND=memory
make e2e BACKEND=mongodb SCALE=2
make e2e BACKEND=couchbase SCALE=2
```

`e2e/run.sh` starts the stack in a Compose project of its own (`timebridge-e2e`), runs the tests, prints the containers' logs on failure and tears it all down. Ports 9092 and the backend's must be free.

## Podman only: check the clock first

Clock skew between the podman VM and host causes tests to fail silently (0 messages received) because Kafka rejects messages with future timestamps. Check and fix before starting the stack:

```sh
HOST_UTC=$(date -u '+%Y-%m-%d %H:%M:%S')
VM_UTC=$(podman machine ssh "date -u '+%Y-%m-%d %H:%M:%S'" 2>/dev/null)
echo "Host UTC : $HOST_UTC"
echo "VM UTC   : $VM_UTC"
```

If the times differ by more than 5 seconds, sync the VM clock:
```sh
podman machine ssh "sudo date -u -s \"$(date -u '+%Y-%m-%d %H:%M:%S')\""
```

Then verify the sync worked (`date -u` on host and VM should match within 1–2 seconds) before proceeding.

## Troubleshooting

**Tests timeout with 0 messages received (clock skew)**: The container VM's clock has drifted from the host — common after macOS sleep/wake with podman. Timebridge logs will show messages stored with `remains=Xm` far in the future. Check it as above, then run again.

**Messages silently dropped with "Broker: Invalid timestamp"**: Same root cause as above — clock skew. Check it as above, then run again.

**Couchbase: "index not found" or "bucket not found"**: its setup in `e2e/run.sh` (`init_couchbase`) did not finish; read the output above the tests.
