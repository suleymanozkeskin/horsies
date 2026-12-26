# PostgreSQL silent-cut failover measurement harness

Measures horsies during a synchronous PostgreSQL primary failure on direct connections,
using the four definitions of the published durable-execution benchmark:

1. **Accepting again after (`t_accept`):** from the cut to the start of the first 30 s with
   no failed submission attempt.
2. **Not acknowledged:** requests not accepted within 60 s of their scheduled time.
3. **Not executed:** requests, acknowledged or not, with no completed result within 30 min
   of their scheduled time.
4. **Completion p99:** end of the run minus its scheduled time across executed requests.

Also reports promotion time from the cut, the horsies share (`t_accept - promotion`),
offered/accepted/completed/backlog per second, worker restarts, steps run more than once,
acknowledged requests missing after failover (must be 0), and post-failover invariants.

## Why a network holder with drop rules

Closing a TCP proxy sends FIN or RST to clients right away. A silent host failure sends
neither. Here `pg-primary` runs inside the network namespace of `pg-primary-net`, which
stays alive. At the cut, `failover_bench.net_blackhole cut` installs IPv4 `INPUT` and
`OUTPUT` drop chains inside `pg-primary-net` (via `nft`, `iptables`, or Linux
`AF_NETLINK` `nf_tables`), while ARP stays active. Then `pg-primary` receives `SIGKILL`.
No client gets a FIN or RST, and new connection attempts to `pg-primary:5432` time out
silently until the multi-host URL moves to `pg-standby:5432` (`target_session_attrs=read-write`).

## Topology and default CPU sets (16 CPUs)

- `pg-primary` + `pg-primary-net`: CPUs `0-2`
- `pg-standby`: CPUs `3-5`
- 4 workers (`--restart=always`, 2 shared async children x 16 seats each): CPUs `6-7`, `8-9`, `10-11`, `12-13`
- Open-loop generator + in-network admin helper: CPUs `14-15`
- Private Docker bridge network only; no host ports are opened.
- A run is marked `VOID` when generator p99 send lag exceeds 100 ms or peak CPU exceeds 80%.

## Usage (on a Linux Docker host with `horsies-fault-tier1:local` built)

```bash
PYTHONPATH=tools/failover-bench python3 -m failover_bench.cli build

# 5-minute rehearsal of both scenarios (no quiet host required):
PYTHONPATH=tools/failover-bench python3 -m failover_bench.cli rehearse \
  --out /tmp/failover-rehearsal --rate 15

# Full quiet-host suite (max-search, 3 x (18 + 25) min main runs, 0 s floor pair, 8x3 parallel pair):
PYTHONPATH=tools/failover-bench python3 -m failover_bench.cli run-suite \
  --out /tmp/failover-suite
```

## Limits of one-host measurement

- Promotion delay (30 s main, 0 s floor) is a fixed input, not a measured Patroni election.
- Clients switch through a two-host PostgreSQL URL, not DNS or a moving load balancer.
- One synchronous standby is present; after promotion no second copy is written until the
  old primary returns in the short-cut scenario.
- All containers share one host kernel and disk.
