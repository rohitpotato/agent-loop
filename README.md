# agent-loop

A read-only Kubernetes triage agent for the k3s lab. You mention it in Slack; it investigates with kubectl in a sandbox pod and answers in the thread.

Design doc: https://claude.ai/artifact/J8MH2trfN4VHnRJ5Q2UFJW

Write-up: [Building a production-ready agent runtime in Go: Architecture](https://rohitpotato.xyz/thoughts/building-a-production-ready-agent-runtime-in-go-architecture) (part 1: the runtime, sandbox and crash recovery)

## How it works

```
Slack (Socket Mode, outbound websocket)
  → slackbot      thread → session; store the message as a pending turn, then ack
  → agent         one actor goroutine per active session claims turns in order
      → model     Claude (streamed), whole transcript each call
      → tools     `shell` → sandbox pod's daemon over HTTP
  → slackbot      placeholder message, updated with progress, then the answer
```

| Package | Job |
|---|---|
| `cmd/loop` | wires everything together |
| `cmd/sandboxd` | exec daemon inside each sandbox pod |
| `internal/slackbot` | Slack in and out |
| `internal/agent` | submit and sweep (`manager.go`), sessions (`actor.go`), the turn loop (`turn.go`), model call (`model.go`), tools (`tools.go`) |
| `internal/sandbox` | create, bootstrap, call and delete sandbox pods |
| `internal/store` | Postgres; `schema.sql` is applied on start |

**Session** = one Slack thread. **Turn** = one message through to the answer. **Step** = one model call, stored as one assistant row in `messages`.

### Sandboxes (v1: no pool yet)

1. The first `shell` call in a session creates a pod in `agent-sandbox` (single-flight: parallel first calls share one pod).
2. The loop waits for the pod IP, then calls `POST /bootstrap` with a random token and the pod's UID. The daemon accepts that once.
3. Every `/exec` carries the token and the expected UID.
4. The pod is deleted when the session has been idle for `SESSION_IDLE` (15m), or on shutdown. `activeDeadlineSeconds` (1h) is the backstop, and every leftover pod is deleted when the loop starts.

**When capacity is full:** a ResourceQuota allows 4 sandbox pods at once. A fifth create is refused, the tool call returns an error, and the agent reports it in the thread. Nothing waits or retries yet.

**Where queued messages live:** in Postgres. The `turns` table is the inbox: each Slack message is stored as a `pending` turn (with its text as step 0 in `messages`) before Slack is acked, and a retried delivery is deduped on the message `ts`. The session's actor claims turns oldest first, one at a time; a message that arrives mid-turn gets a ⏳ reaction and waits. The actor's channel only carries wake-ups.

**Crashes and retries:** every message is saved as it is produced, so a turn resumes from its last saved step. Each claim bumps the turn's `fence`, and every write checks it, so a process that lost the turn can't write. A sweep every 30 s (and once at startup) wakes sessions with open turns; at startup that resumes turns a dead process left `running`. Transient API errors (429, 529, 5xx, dropped connections) are retried with backoff; a turn claimed 3 times fails and says so in the thread.

## Run locally

Needs only Docker.

```bash
cp .env.example .env    # fill in the API key and Slack tokens
make db                 # Postgres on :5432
make sandboxd           # sandbox daemon on :8080 (uses ~/.kube/agent-read-only.yaml)
make run                # the loop
```

Slack app: create it from `slack-app-manifest.yaml`, generate an app-level token with `connections:write`, install it, and invite the bot to a channel.

## Deploy

1. Build and push both images (`make images`, then push to ghcr.io).
2. Postgres: create a role and database by hand:
   ```sql
   CREATE ROLE agentloop LOGIN PASSWORD '...';
   CREATE DATABASE agentloop OWNER agentloop;
   ```
3. Put the secrets in Vault at `kv/agent-loop` (keys in `agent-loop/loop.yaml` in k8s-apps).
4. The manifests live in [k8s-apps](https://github.com/rohitpotato/k8s-apps) under `agent-loop/`, synced by the `agent-loop` Argo CD Application.
5. Label any namespace whose HTTP ports the agent may curl: `kubectl label ns <ns> agent-debuggable=true`.

## Not yet

Warm pool, interrupts, OTel/Phoenix, evals, leases for multiple replicas. See the design doc's roadmap.
