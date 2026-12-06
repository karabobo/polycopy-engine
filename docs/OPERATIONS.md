# Operations

Production commands; authorization and pause handling follow
[`@AGENTS.md` · 安全与操作权限](../AGENTS.md#安全与操作权限).

## 服务器与命令目标

项目支持多服务器独立部署。对每台服务器分别核对版本、配置、账本和服务状态。

下表是各服务器当前版本与运行状态的**唯一维护处**：每次部署、停启、暂停/恢复或账本操作后，
在同一提交中更新对应行并写明核验时间；PLAN、SERVER_DEPLOYMENT 等只链接本表，不复述状态。
操作经过与证据记在 `@RELEASES.md` — “Production releases”。

| 服务器 | SSH 别名 | 最近核验状态 |
| --- | --- | --- |
| 阿里云菲律宾 `8.220.180.39` | `aliyun-8-220-180-39` | `current=6b38167`，`previous=1e512b8`，schema 49，账本 `polycopy-33d0-fresh.sqlite`。2026-12-06 06:11 CST 核验：引擎（PID 372623）为 `running-allowed`，跟单对象为 leader 1–4，V2 下单已开启，单笔买入上限 100 USDC；Web 面板、通知和 ops-apply 套接字均 active。面板保留 `20-ledger-condition.conf`；引擎、面板和套接字重启服务器后需手动启动。needrestart 不自动重启引擎（OPS-08）。 |

`47.238.228.42`（`ali-47`）已于 2026-12-05 按用户决定停用并移出本表，停用前为 `014e62a`、schema 40、已暂停并停止引擎；历史记录见 `@docs/releases/2026-11.md` — “Production releases — 2026-11”。

8.220.180.39 FUND-12 停机诊断记录见 `@docs/SHARED_FUNDING.md` — “零成交回执与预算读取的停机核对（FUND-12）”。

本页通用 SSH 命令使用显式选择的 `TARGET_HOST`，例如：

```bash
export TARGET_HOST=aliyun-8-220-180-39  # 新增服务器时改为其 SSH 别名
```

已登录目标服务器时只执行引号内命令。
`deploy/` 中的远程发布、备份、工具链及安装脚本仍固定指向
`aliyun-8-220-180-39`，尚未适配其他服务器；下文这些本地脚本示例仍使用该固定目标。
运行本地命令时使用对应版本的仓库检出。SSH 使用密钥登录。

## Layout

| Item | Path |
|---|---|
| Releases | `/opt/polycopy-engine/releases/<full-commit>`; `current` points at the live one |
| Binaries | `/opt/polycopy-engine/current/target/release/` |
| Public environment | `/etc/polycopy-engine/persistent-public.env` |
| Credentials | `/etc/polycopy-engine/credentials/` (systemd `LoadCredential`, root-only) |
| Database | 以目标服务器 `persistent-public.env` 的 `POLYCOPY_DB_PATH` 为准；8.220.180.39 当前账本为 `/var/lib/polycopy-engine/polycopy-33d0-fresh.sqlite`（2026-11-26 起）。2026-11-29 核对：数据目录只有这一个账本，根分区上已找不到更早的 `polycopy-leader-new-20261112T180504Z.sqlite`、`polycopy-20261103.sqlite`、`polycopy.sqlite`，`backups/` 中也没有它们的备份 |
| Backups | `/var/lib/polycopy-engine/backups/` |

**Services:**
- `polycopy-engine-persistent`: the trading engine.
- `polycopy-engine-notify`: Feishu alerts.
  通知器读取启用 Leader 的 REST 完成游标；引擎运行时落后超过 120 秒会提醒，追上后发送恢复提醒，发送失败下轮重试。该告警表示回填进度，不代表 WS 中断或 Leader 有新成交。
- `polycopy-engine-book-sampler`: read-only, credential-free; installed only on `8.220.180.39` (currently stopped).

All run as the `polycopy-engine` user.

## Ops panel

```bash
ssh -t "$TARGET_HOST" /opt/polycopy-engine/current/target/release/ops_panel
```

| Page | Keys |
|---|---|
| Any | `1` overview, `2` logs, `3` config, `Tab` next page, `q` quit |
| Overview | `↑↓` select a service; `s` start, `t` stop, `r` restart (each asks for confirmation) |
| Logs | `←→` switch service, `i` important only, `Space` pause, `↑↓` / `PgUp` / `PgDn` scroll, `End` follow |
| Config | `↑↓` select a leader; `e` opens `$EDITOR` |

After `e`, the panel asks you to:
1. save and close the editor, which leads to a preview;
2. press `y` to apply, `e` to edit again, or `n` to discard;
3. press `y` if it asks to restart the engine.

The panel display connection is read-only. Applying configuration invokes
`copy_config_apply`, which takes the engine lock, applies pending migrations
and writes configuration; follow `@docs/OPS_PANEL.md` — “修改配置”.

## Service state and logs

```bash
ssh "$TARGET_HOST" 'systemctl status polycopy-engine-persistent polycopy-engine-notify --no-pager'
```
```bash
ssh -t "$TARGET_HOST" 'journalctl -fu polycopy-engine-persistent'
```
```bash
ssh "$TARGET_HOST" systemctl restart polycopy-engine-persistent
```

The engine reconnects the activity websocket after 60 s without a message. The `reconnecting in 3s` lines that follow are normal.

Engine exit codes and systemd restarts (`Restart=on-failure`, `RestartSec=30s`):

| Code | Meaning | Restarted |
| --- | --- | --- |
| 20 | Engine lock already held | No |
| 21 | Fuse open or paused (including after `pause`) | No |
| 22 | Configuration or other fail-closed startup error | No |
| 23 | Unresolved reconciliation | No |
| 24 | Budget state | No |
| 25 | Venue unreachable during startup (transport failure, 5xx, 429), before any order work | Yes, every 30 s |

Codes 20–24 are listed in `RestartPreventExitStatus` and need an operator. Code 25 was added after OPS-04: on 2026-11-14 an OS upgrade restarted the engine, credential derivation hit a network error, and the old exit 22 left it down for about 12 hours. A credential rejection (4xx) still exits 22.

**needrestart (OPS-08):** after unattended security upgrades, needrestart must not restart the engine: an automatic restart skips the pause-and-drain procedure. On 8.220.180.39, `deploy/needrestart/50-polycopy-engine.conf` is installed as `/etc/needrestart/conf.d/50-polycopy-engine.conf` (mode 0644). It excludes `polycopy-engine-persistent*` units from automatic restart; the notifier still restarts. `needrestart -r l -b` lists, without restarting, which services still run outdated libraries, so restart the engine through the release procedure during a maintenance window or the next deploy.

`polycopy-engine-notify` sends one Feishu card when the engine stops and one when it is running again, with the downtime. While the engine stays down it repeats the alert every hour (`引擎仍未运行`).
If `systemctl` itself cannot be run, the state is unknown: the notifier sends nothing and keeps the last acknowledged state, and logs `engine-state alerts are OFF` once.

The notifier is not part of the release artifact. It runs from `/opt/polycopy-engine/notify/notify.py` (unit `polycopy-engine-notify`). Its cursor is `cursor.json` in `NOTIFY_STATE_DIR`; on 8.220.180.39 the drop-in `polycopy-engine-notify.service.d/20-new-ledger.conf` sets a per-ledger directory, so check `systemctl cat polycopy-engine-notify` first. To update it, copy the old script and that `cursor.json` aside, install the reviewed `tools/notify/notify.py` from `main` with mode 0644, and restart only `polycopy-engine-notify`. Do not edit the script on the server: changes made there are not in Git and are lost on the next update.

## Change execution lane count

This changes concurrency inside one engine, not the number of engine processes.
It does not change shares, prices, budgets, or the shard algorithm/version.

1. Use the target lane count specified by the task. Verify the
   installed engine reads `execution_schedule.lane_count` at startup.
2. Make a backup before any administrative fuse change. Use `pause` from [`@docs/OPERATIONS.md` · Fuse: status, pause, resume](#fuse-status-pause-resume) to
   close admission and let in-flight work finish. Check that the engine exits;
   stop its service before continuing. Do not force a hung submission into a
   terminal state.
3. Inspect all accounts for non-terminal intents, unfinished attempts, queued
   events and open cases. If any remain, reconcile/drain under the old schedule
   and defer the switch. Only undo the administrative pause created for this
   operation; do not clear a pre-existing or newly raised financial fuse.
4. Run the reviewed `deploy/set_lane_count.py` as the engine service user, using
   the exact canonical database path configured for the engine and a new backup
   path inside the existing private backup directory. Example arguments:
   `--database <database> --backup <new-backup> --expected-lanes 1 --lanes 3`.
   The operator takes the engine lock, rejects live/unresolved work, creates an
   integrity-checked mode-0600 SQLite backup, and atomically updates only the
   schedule's count/timestamp. It never migrates or submits an order. A mismatch
   or error refuses the change; inspect the exit status before restarting.
5. Restart the same engine service. Verify the single process, unchanged binary
   and trading configuration, persisted target count, ingestion progress and
   absence of startup/reconciliation errors. Record the change in `@RELEASES.md` — “Production releases”.

To revert the count, repeat this procedure with the current count as
`--expected-lanes` and the old count as `--lanes`. Never restore a whole backup
over trades made since the switch, or rewrite the schedule while work remains.

Offline verification: `python3 -m unittest deploy/test_set_lane_count.py`.

## Fuse: status, pause, resume

These commands run as the service user with the production environment.
- They work while the engine runs.
- They never migrate.
- `pause` and `resume` require a reason; the rest of the command line is used as the reason.

```bash
ssh "$TARGET_HOST" 'systemd-run --wait --pipe -q -p User=polycopy-engine -p EnvironmentFile=/etc/polycopy-engine/persistent-public.env /opt/polycopy-engine/current/target/release/persistent_control status'
```
```bash
ssh "$TARGET_HOST" 'systemd-run --wait --pipe -q -p User=polycopy-engine -p EnvironmentFile=/etc/polycopy-engine/persistent-public.env /opt/polycopy-engine/current/target/release/persistent_control pause manual stop'
```
```bash
ssh "$TARGET_HOST" 'systemd-run --wait --pipe -q -p User=polycopy-engine -p EnvironmentFile=/etc/polycopy-engine/persistent-public.env /opt/polycopy-engine/current/target/release/persistent_control resume manual resume'
```

`status` prints either `running-allowed` or `paused` with the time, actor and reason.

## Other `persistent_control` commands

`venue-probe <token-id>...`（1–10 个十进制 token）只读查询交易所对每个 token 的返回：市场版本、价格步长、negRisk、手续费参数，以及认证账户的条件资产余额和授权（EXEC-31），并输出引擎实际使用的严格持仓 `strict_position`（V2 市场读 PositionManager，见 ADR 0006）和 `v2_position_source` 是否已配置，以及 V2 市场下单开关 `v2_orders`（`refuse`／`sign`）。不迁移、不获取引擎锁、不写数据库、没有下单路径，引擎运行时也可以用；每项单独报告，查询失败显示为 ERROR，不会显示成 0。

`dump-trades <attempt-id>` 只读检查已提交的 FAK／GTD，包括已终结尝试，不迁移或获取引擎锁。
FAK 查询精确订单状态与提交后 30 分钟的认证成交记录；空结果不等于无成交证明。
设置 `POLYCOPY_GTD_CHAIN_RPCS` 后还运行独立 RPC 的精确哈希缺席检查，说明见
`@docs/SHARED_FUNDING.md` — “FUND-12 修复行为”。

延迟 FAK 自动恢复同样读取引擎环境中的 `POLYCOPY_GTD_CHAIN_RPCS`；至少配置两个独立
HTTPS Polygon RPC。部署后检查完整历史和链上读取是否成功；历史未决事项继续使用
对账工具处理。证据与超时规则见 `@docs/SHARED_FUNDING.md` — “延迟 FAK 证据闭环（EXEC-07）”。


The `reconcile-*`, `resolve-*`, `cancel-overdue-pre-submit`, `release-definitive-rejection`, `mark-attempt-gtd-uncertain`, `reconfigure` and `init-config` commands work differently from the fuse commands:
- they take the engine lock, so **stop the engine first**;
- they migrate the database before running;
- the authenticated ones check that the credential matches the database account.

Choose the command for the diagnosed state and verify
its arguments and evidence requirements before writing. A crash-left
`submitting` attempt is recovered with `reconcile-uncertain <attempt-id>`. That
command queries the venue first and never resubmits.

A `blocked_recovery` / `retry budget exhausted` case, where every attempt in the window was definitively rejected, is closed with the command matching the rejection evidence:
- `resolve-exhausted-fak-no-match <intent-id>`: every attempt was rejected with FAK `no orders found to match`;
- `resolve-exhausted-maker-only-crossing <intent-id>`: every attempt was a post-only `order crosses book` rejection;
- `resolve-exhausted-signature-rejection <intent-id>`: every attempt got HTTP 400 with an `invalid ... signature` error, for example an order signed for the V1 exchange on a Polymarket V2 market (EXEC-30). A 400 means the venue never created the order.

These commands are database-only. They refuse fewer attempts than the retry window, any attempt with other evidence, and any reservation still `reserved`. They mark the intent `rejected` and close the case, but never replay the signal. Resuming trading (`resume <reason>`) is a separate operator step.

A pre-submit SELL case `balance_drift` / `computed sell quantity is not positive`
with no order attempt is closed with:
- `resolve-no-virtual-lot-sell <intent-id>` when the leader/token virtual lot is absent or zero;
- `resolve-dust-lot-sell <intent-id>` when the lot is a positive remainder below 0.01 shares (EXEC-13). Such a lot rounds to an empty order and can never be sold. The lot is left unchanged, and from `EXEC-13` onward sizing rejects later sells on it without opening a case.
- `resolve-reserved-sell <intent-id>` when an older submitted SELL of this leader/token still reserves the entire rounded lot (EXEC-22). It refuses missing/insufficient reservations, an attempted later intent or another case type; it rejects only the later signal and leaves the earlier order, reservation and lot unchanged.

These commands mark the intent `rejected`, never replay the signal, and refuse any other lot size or an intent with an attempt.

When the lot's tokens left the account outside the engine (sold by hand on the website, or moved away), the venue position is gone but the virtual lot stays. Close that case with `resolve-external-exit-sell <intent-id> [--apply]`. To clear such a lot before a leader SELL trips the fuse, use `clear-external-exit-lot <token-id> [--apply]` (EXEC-34).
- Both commands first run the strict, V2-aware venue position read that SELL sizing uses. Without `--apply` they print the position and tracked lots and change nothing.
- They write only when the read succeeds and returns `0`, or a dust remainder below the 0.01-share minimum order quantity while exactly one leader holds a larger lot on the token. A hand sale of 101.85 out of 101.851852 shares leaves such a remainder. A sellable position is genuine drift and stays open; a failed read changes nothing.
- They also refuse a token with any other non-terminal intent or live order attempt, and an intent that has an attempt.
- With `--apply`, one transaction sets the tracked lots to what the venue holds: `0` for every lot, or the dust remainder on the one lot. Later sells on a dust lot are rejected without opening a case (EXEC-13). The case command also rejects the intent and closes the case, recording the cleared quantities in the resolution.
- Nothing is signed, submitted or replayed, and resuming trading is still a separate `resume <reason>`.

A pre-submit case `balance_drift` / `intent state changed during sizing` left by
the deadline-sweep race fixed in EXEC-15 (the sweep cancelled an owned intent
while it was being sized) is closed with `resolve-expired-sizing-race <intent-id>`.
It requires an intent in `needs_reconcile` with no order attempt, no other open
case, and an expired decision deadline; it marks the intent `cancelled` /
`decision deadline expired`, releases its unsent hold and market slot, and
never replays the signal. From EXEC-15 onward the sweep skips intents owned by a
lane, and sizing reports such a concurrent expiry as `Expired`, not a case.

A GTD escalated before EVIDENCE-02 as `strict_query_failure` / `GTD live-order
lookup failed after expiry margin…` (attempt `uncertain`, intent
`needs_reconcile`) is returned to its normal terminal path with
`requeue-gtd-ws-terminal <attempt-id>` only when the authenticated user channel
already holds that exact order's CANCELLATION with `size_matched` equal to its
confirmed members. It restores `accepted` / `in_progress` and closes that case;
the next poll finalizes or releases from that evidence in the usual transaction.
It refuses without that evidence, with another open case on the intent, or for a
superseded attempt, and never submits, replays or reads the chain.

An accepted FAK isolated by EVIDENCE-02 (`unknown_submission` / `accepted FAK
has no venue terminal evidence after settlement wait; token isolated`) whose
CANCELLATION never arrives (for example, events rejected before EVIDENCE-02 are
not replayed, and a fully consumed FAK may have no remainder to cancel) is
closed by an operator with `resolve-isolated-fak <attempt-id> [--apply]` while
the engine is stopped. After the 45-minute settlement wait it reads the
authenticated account's complete unfiltered trade history from submission to
now and requires every trade naming the exact order hash to be a confirmed,
in-limit taker fill of that token that equals the durable confirmed WS members
trade by trade (no trade and no member is the zero fill). Any maker reference,
unconfirmed or extra trade refuses. The receipt goes through the normal
delayed-FAK path: a zero fill closes the attempt (an expired intent is
cancelled and releases its hold), a fill finalizes, and the isolation case is
resolved with an operator resolution. Without `--apply` it writes nothing. It
never submits, cancels, replays or reads the chain; `resume` stays separate.

## Shared funding (opt-in, not yet activated)

No account uses the shared-funding ledger until the owner explicitly enrolls it.
The module is inert for an account without a `shared_funding_accounts` row, so
the current engine behaves exactly as before. `funding_control` is the operator
entry point.

`status` and the dry-run form of `rebase`/`health` open the database
**read-only**: they take no engine lock, run no migration and write nothing, so
they may run while the engine is running. They still perform read-only network
evidence calls, so both need `POLYCOPY_FUNDING_RPC_URLS`. `enroll`,
`maintenance`, `rebase --collect` and the `--apply` form of `rebase`/`health` take the engine lock
and migrate first: **stop the engine before running those**.

```bash
export POLYCOPY_DB_PATH=/var/lib/polycopy-engine/polycopy.sqlite
export POLYCOPY_FUNDING_RPC_URLS=https://rpc-a.example,https://rpc-b.example
funding_control status
funding_control enroll <account-id> --collateral <0x…> --history-start-block <block>
funding_control maintenance <account-id>
funding_control rebase <account-id>          # read-only proof; prints the result
funding_control rebase <account-id> --collect # engine stopped; persists audit progress only
funding_control rebase <account-id> --apply  # engine stopped; complete proof then atomic baseline
funding_control health <account-id>          # read-only proof
# Engine health renewal owns its process-bound lease. An independent CLI
# health --apply cannot take over that session or revive an expired lease.
```

`status` includes both current holds and unretired canceled-order holds in
`held`, `available` and `active_holds`; retired obligations and other accounts
are excluded. These fields report ledger totals; the engine checks admission separately.

A read-only `health` check can inspect a ready account owned by another process,
even after its lease expires. It captures a consistent read snapshot and then
runs the normal RPC/venue proof. It cannot transfer the session, renew a lease,
change the baseline or open admission. A non-ready account still has no health
request; use reconciliation diagnostics for that state. `health --apply`, the
engine renewal loop and submission continue to require the existing session
and unexpired lease. For a stopped/expired engine, recovery remains verified
rebase/startup reconciliation; a successful dry run is not recovery approval.

History collection never skips old orders or treats the latest venue balance as
an imported baseline. It uses bounded cash and zero-fill segments; a checkpoint
cannot release cash. `--collect` and `--apply` are mutually exclusive. Both take
the engine lock and may install migrations; the plain dry run remains strictly
read-only. Retry an interrupted collection with the same command. Saved segments
are independently re-proved from both RPCs before continuing, so recovery can
repeat historical RPC work. Invalid progress is discarded without modifying
financial records. Changed ledger inventory requires a complete fresh audit.
See [`@docs/SHARED_FUNDING.md` · Complete-history bootstrap and segmented reconciliation](SHARED_FUNDING.md#complete-history-bootstrap-and-segmented-reconciliation).

Keep the configured start strictly before every uncovered order. Unsupported
legacy payloads, contradictory fills, unavailable historical state, provider
disagreement or missing receipts block collection; never advance the start to
hide them. Reserve a no-manual-trading/transfer window for final proof/adoption.
The actual account and configured providers still need a full dry run before
activation. Migration 0032 is additive audit storage; back up before installing,
and an older binary may require the pre-migration schema. Restoring that backup
is safe only if no financial activity or ledger changes occurred after it;
otherwise keep the current database and use a reviewed recovery that preserves
all subsequent orders, fills and obligations. Never overwrite later financial
history merely to make an old binary start.

Activation order:

1. Back up, then deploy the release (migrations 0027-0033 apply when the engine
   starts).
2. Stop the engine; `funding_control enroll …`; then `funding_control rebase …`
   (dry run), optionally `--collect` for durable audit progress, and only then
   `--apply` after the complete proof passes.
3. **Start the engine.** Startup re-closes admission by design (the offline
   proof came from another process), and the engine itself then runs the same
   verified reconciliation under its own process session and reopens admission.
   An offline `--apply` alone never opens trading. If an enrolled account is
   started without `POLYCOPY_FUNDING_RPC_URLS`, startup fails with a config
   error and admission stays closed. An operator `maintenance` gate is never
   auto-reopened.
   If unfinished work remains after the restart (for example an accepted GTD,
   an expired never-submitted attempt or an open case), **startup does not
   fail**: new-order admission stays closed, the runner polls/recovers/sweeps
   that work, and a background retry proves and opens admission only once the
   ledger is quiescent. The pre-existing startup refusals (open recovery case,
   `submitting`/`uncertain` attempt) and any fuse still apply.
4. The engine renews the 30 s lease when the RPC endpoints are configured
   (interval `POLYCOPY_FUNDING_HEALTH_SECONDS`, default 10 s, clamped 1-20 s).
   Without that variable the loop is inert.

## Deploy a release

默认在本地构建 Linux 发布程序，服务器不编译源码。

1. 确认待发布提交已合并 main 且 CI 通过，按 `@docs/OPERATIONS.md` — “Local Linux artifact upload (FUND-10)”在本地构建、核验并上传到明确选择的服务器。
2. 备份数据库和配置，记录配置指纹；暂停新任务并等待在途操作结束，然后停止主引擎。原有熔断或对账事项按对应恢复流程处理。
3. 核对上传产物的校验和、动态库依赖及安全探针；持引擎锁原子切换 `current`，保留旧版本和备份。迁移只按发布版本的实际需求执行。
4. 启动服务，在暂停状态核验新进程的可执行文件、资金缓存及账本状态。部署前运行中的服务在核验通过后恢复原状态，这是已授权部署的一部分，不另行确认；部署前已暂停、熔断或核验发现未决事项时保留暂停并报告。
5. 对比配置指纹，在 `@RELEASES.md` — “Production releases”记录结果，并创建本地标签 `prod-YYYYMMDD-<short-hash>`。只有通知程序或其单元变更时才更新、重启通知服务。

上传中断不会改变 `current`；先检查失败目录和上传记录，不能覆盖已有版本目录。
`deploy/remote-release.sh` 是固定指向旧服务器的远程编译工具，不用于默认发布。

**Rollback:** first verify that the previous binary supports the current schema.
For a compatible schema, switch `current` to the previous release and apply the startup checks in step 4. A migration requires a recovery plan that preserves
subsequent trades; do not overwrite newer ledger data with a pre-release backup.

## Backups

下列脚本备份 `8.220.180.39`。

```bash
deploy/backup-db.sh pre-0023
```

- Makes a consistent online copy without stopping anything.
- 备份对象是服务器 `/etc/polycopy-engine/persistent-public.env` 中唯一的 `POLYCOPY_DB_PATH`，
  在服务器上读取；变量缺失、重复或不是绝对路径时拒绝备份。文件名以该账本的文件名开头，
  例如 `polycopy-20261103-20261105T153146Z-<label>.sqlite`；成功输出带 `source=` 供核对。
  2026-11-05 之前脚本固定备份已归档的 `polycopy.sqlite`，不是当前账本。
- The label must match `[a-z0-9-]{1,40}`.
- The copy is integrity-checked and stored root-only in the backup directory.
- 脚本固定连接 SSH 别名 `aliyun-8-220-180-39`，本机需在 `~/.ssh/config` 定义该别名；
  否则主机名可能被本地代理 DNS 解析到其他地址后断开，脚本报告未生成备份：

```sshconfig
Host aliyun-8-220-180-39
    HostName 8.220.180.39
    User root
    IdentityFile <本机私钥路径>
    IdentitiesOnly yes
```

## Releases on disk

```bash
ssh "$TARGET_HOST" 'readlink /opt/polycopy-engine/current; ls /opt/polycopy-engine/releases/; df -h /'
```

Keep `current` and the previous release, including their installed binaries.
Check systemd executable paths before removing older build directories; the
book sampler on `8.220.180.39` uses `current`, rather than a pinned `c0cd23d` release.

After backing up retained data and verifying the local archive, remove an old
build directory by its full path:
```bash
ssh "$TARGET_HOST" 'rm -rf /opt/polycopy-engine/releases/<full-commit>/target'
```
Source trees and runtime data remain separate from build-directory cleanup.
The completed cleanup is recorded in `@docs/releases/2026-11.md` — “8.220.180.39 停机与本地归档 — 2026-11-02 04:15 CST”.

## ssh connection drops

`Connection closed by … port 22` before a command runs means the host dropped the connection under `MaxStartups`, caused by scanner traffic. The command did not run: retry it.

## Activity group confirmation (migration 0033)

The signal-group change adds durable observations, snapshots, members, credits
and per-account claims. Before rollout, back up the database and read
[`@docs/DUAL_ACTIVITY_EXECUTION.md` · Group confirmation configuration and limits](DUAL_ACTIVITY_EXECUTION.md#group-confirmation-configuration-and-limits).
The optional `POLYCOPY_SIGNAL_RPC_URLS` setting supplies independent HTTPS Polygon
providers for off-path confirmation. Without it, additional members remain
unconfirmed and only the first provisional Activity credit is available.
An old binary requires a compatible schema;
use the recorded backup/rollback procedure for this migration.

## Exchange V3 fill signals (ADR 0005)

Optional and off by default. To enable, set in the service environment:

- `POLYCOPY_CHAIN_SIGNAL_RPCS`: 1–3 distinct `https://` Polygon endpoints, comma-separated. They may embed provider keys, so keep them out of Git and out of reports.
- `POLYCOPY_CHAIN_SIGNAL_POLL_MS` (optional): default 300, allowed range 100–2000.

Without `POLYCOPY_CHAIN_SIGNAL_RPCS` the engine runs Activity WS and REST only. Invalid values fail startup. Enabling it is a production configuration change (see [`@AGENTS.md` · 安全与操作权限](../AGENTS.md#安全与操作权限)); apply it with a pause, drain and restart.

Telemetry (endpoints are named by index):

- `CHAIN_SIGNAL_EVENT`: enabled, gap, rejected, poll failure.
- `CHAIN_SIGNAL`: one line per applied log, with `block_lag_ms` and outcome.
- `CHAIN_SIGNAL_STATS`: per endpoint every 60 s, covering head, cursor, polls, errors, range retries, logs, ingested, rejected and skipped blocks.

`range_retries` counts `eth_getLogs` answers such as `invalid block range params` from a load-balanced provider whose backend has not reached the reported head. The range is retried on the next poll without backoff and is not an error.

On-chain observations are stored with source `onchain_ws`.

## V2 position reads (ADR 0006)

The CLOB balance endpoint cannot see PositionManager positions, so the strict position query reads V2-market tokens on chain. Set in the service environment:

- `POLYCOPY_POSITION_RPCS`: 1–3 distinct `https://` Polygon endpoints, comma-separated, tried cyclically from the last successful endpoint (initially the first configured endpoint) (2 s timeout each). They may be the same endpoints as `POLYCOPY_CHAIN_SIGNAL_RPCS`, and they may embed keys, so keep them out of Git and reports.

Without it, every V2-market position read fails strictly (a SELL on such a token goes to `needs_reconcile`); V1 tokens are unaffected. Invalid values fail startup. Setting it is a production configuration change; apply it with a pause, drain and restart. `persistent_control venue-probe` shows `v2_position_source` and each token's `strict_position`.

## V2 market orders (EXEC-31 phase 3)

Signing orders on Polymarket V2 markets (Exchange V3 position orders) is off by default: the preparer refuses them before signing, as since EXEC-30. Two service-environment settings control it:

- `POLYCOPY_V2_MARKETS`: `refuse` (default when unset) or `sign`. Any other value fails startup.
- `POLYCOPY_V2_MAX_ORDER_USDC`: per-order USDC cap for V2-market BUYs, a cent amount from 1 to 1000. Required with `sign`; ignored with `refuse`.

`sign` also requires `POLYCOPY_POSITION_RPCS`, so V2 SELLs can be sized from the strict PositionManager read; otherwise startup fails.

How the cap applies to a BUY whose market reports `v2`:

- The leader policy's `max_order_notional` is lowered to the cap. Proportional and notional sizing shrink to it.
- A sizing mode that never shrinks (fixed shares, fixed tiers, same-market balancing) is rejected above the cap. So is the GTD maker repricing after a no-fill FAK.
- If the market version cannot be read, the BUY is rejected.

V1 markets and all SELLs are unaffected. Enabling `sign` is a production trading change; apply it with a pause, drain and restart.

**Tick changes (EXEC-33):** the signing client caches each token's tick once and never refreshes it, while the post-only GTD paths price against a fresh market read and persist that tick on `copy_intents.tick_size` before signing. The preparer now validates the price against the persisted tick (seeding the client cache, no extra request) and passes the price with trailing zeros removed, so a market whose tick moved from 0.01 to 0.001 no longer has valid prices such as `0.251` or `0.760` refused locally. The persisted envelope keeps the decision's price verbatim. FAK paths keep the client's cached tick.

To disable new V2 order signing on the current release, pause and drain the engine, set `POLYCOPY_V2_MARKETS=refuse` in the service environment, then restart the engine. Verify that `persistent_control venue-probe` reports `v2_orders refuse` before an authorized resume.

## Activity WS connection count and telemetry

The new supervised ingest runtime defaults to three official WS connections.
Set `POLYCOPY_ACTIVITY_WS_CONNECTIONS=1`, `2` or `3` in the existing non-secret
service environment during configuration apply. Invalid values fail startup; this setting never changes trading risk
limits.
There is no new migration for the connection pool.

Preserve `WS_EVENT`, `WS_STATS`, `WS_MESSAGE` and `WS_GAP` output for a bounded
observation window. The read-only `ingest_latency_report` includes per-connection
coverage/timing and refuses a complete-telemetry result on reported gaps or
unprocessed observations. See [connection-pool behavior and evidence limits](
DUAL_ACTIVITY_EXECUTION.md#official-activity-ws-connection-pool). Measure live connection coverage and latency in the observation window.

### Read-only retained-funding feasibility

With `POLYCOPY_DB_PATH` pointing to the desired ledger, run
`funding_control retained-plan <account-id> --observed-balance <amount>`.
This diagnostic also works on an isolated copy and with an engine lock held.
It never migrates, enrolls, changes positions, releases obligations or sets a
baseline. There is no `--apply` form. The observation is not authenticated by
this command; do not interpret its headroom field as spendable funds. Malformed
or unfinished work returns no headroom estimate. See [retained-history
feasibility](SHARED_FUNDING.md#retained-history-feasibility-before-cash-activation).


For a chain-only historical diagnostic on an already enrolled isolated copy,
run `funding_control cash-audit <account-id>` with two independent endpoints in
`POLYCOPY_FUNDING_RPC_URLS`. This command has no apply/collect mode, writes no
progress and requires no venue credentials. Check historical RPC coverage and log
range limits before launching a large scan; failures are not empty history.
See [`@docs/SHARED_FUNDING.md` · Independent cash-history diagnostic](SHARED_FUNDING.md#independent-cash-history-diagnostic)
for the distinction between matched cash evidence and release authority.


## Opt-in cash cutover (migration 0034)

This is the FUND-06 alternative to a global historical cash bootstrap, with the
same engine lock, account binding and independent safety gates. It does not
correct historical position lots or enable an unenrolled account automatically.
Back up the database before applying the cutover.
For an already enrolled account, close admission and drain/stop the engine before
applying; unresolved submissions/open cases remain blockers.

```text
funding_control cash-cutover <account-id>          # read-only capture/proof, no lock or migration
funding_control cash-cutover <account-id> --apply  # stopped engine; lock, migration, atomic adoption
```

The dry run must use a database already migrated to 0034 (or a migrated isolated
copy); it never migrates production. No `--collect` mode is supported. Included
cash is not subtracted twice; unresolved BUYs retain their principal and verified
fee ceiling. A missing fee snapshot is reported as a blocker when the order cannot
otherwise be covered. Retained member amounts are included in `status` held cash.

Successful apply opts this account into cash-mode restart/background recovery.
The trading process still invalidates the offline session and re-proves before
opening admission. After 60 seconds the background loop attempts a brief refresh boundary only
when already quiescent; it does not interrupt a healthy busy account to wait
for accepted GTD orders. Lease expiry
or a cash-health failure also requests refresh. Explicit operator maintenance
requires a stopped-engine, verified apply to clear. No manual balance number can
install a baseline; a health observation alone cannot raise it.

Migration 0034 is additive but changes the authority used by the new binary.
Do not run an older binary against an activated cash-mode database: it does not
understand retained members. Rollback requires the pre-activation backup and the
existing financial reconciliation/rollback procedure, not just a binary switch.

## Local Linux artifact upload (FUND-10)

以下命令在本地执行。构建机需要 Rust 的 `x86_64-unknown-linux-gnu` 目标、
`cargo-zigbuild`、Zig 和 `llvm-objdump`；macOS 可用
`export LLVM_OBJDUMP="$(xcrun --find llvm-objdump)"` 指定检查工具。
服务器只需要运行时依赖，不需要安装 Rust、Cargo 或 Zig。

从干净的 main 检出构建已通过 CI 的确切提交：

```sh
RELEASE_COMMIT=$(git rev-parse HEAD)
BUILD_DIR="$PWD/../polycopy-linux-build/$RELEASE_COMMIT"
bash deploy/local-linux-build.sh "$RELEASE_COMMIT" "$BUILD_DIR"
python3 deploy/upload-linux-release.py "$BUILD_DIR" --check-only
```

构建脚本使用该提交的 `git archive`，编译全部功能，并检查 Linux x86-64 ELF、
glibc 版本要求、`copy_persistent` 内嵌的提交号及 9 个程序的 SHA256。产物目录在仓库外。

上传脚本会核验 `COMMIT` 中的提交在 `origin/main` 上可达（禁止直接上传未合入 `main` 的分支提交），并沿用 `POLYCOPY_DEPLOY_HOST` 白名单（默认且仅允许 `aliyun-8-220-180-39`）。多服务器发布（例如新增服务器）复用同一模块的打包、主分支校验与远端校验函数，明确传入 SSH 目标：

```sh
TARGET_HOST=<ssh-alias>
python3 - "$BUILD_DIR" "$TARGET_HOST" <<'PYUPLOAD'
import importlib.util
import subprocess
import sys
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "release_upload", Path("deploy/upload-linux-release.py").resolve())
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
archive, commit = module.prepare(sys.argv[1])
module.verify_on_main(commit)
subprocess.run([
    "ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
    "-o", "ConnectTimeout=15", sys.argv[2], module.remote_command(commit),
], input=archive, check=True)
PYUPLOAD
```

上传将 `COMMIT`、`SHA256SUMS` 和 `target/release/` 下的 9 个程序写入新的
`releases/<full-commit>` 目录。已有目录（包括未完成的上传）会被拒绝覆盖。
上传不切换 `current`，不启动服务，不修改配置或数据库。

The remote check verifies all checksums and invokes **only `lock_probe` with no
arguments**, in an empty environment. Its reviewed entry point prints
`usage: lock_probe <lock-path>` and exits 2 before accessing any lock or database.
This checks the probe’s Linux loader and basic execution compatibility. Do not use generic
`--help` probes on trading binaries: some entry points do not implement them.
`probe.log` remains in the version directory. Local script tests use synthetic executables.

After successful upload/checks, atomically switch
`current` to that exact version. Then follow the migration/configuration and
paused-fuse warmup procedure; trading resume remains a separate operation.
A PR merge may introduce a different commit: build and record the chosen reviewed
release commit explicitly, rather than relabelling artifacts with a new hash.

The 834ae93 release passed the upload-time Linux lock_probe check (see
RELEASES). The paused warmup procedure is described next.

**Paused startup with venue cash cache:** after the engine lock, configuration,
schedule, recovery and authenticated account checks pass, cache-enabled accounts
can initialize the background cache while the fuse remains paused. The process
waits before starting ingestion, metadata warmers or the execution runner. Cache refresh leaves the operator fuse unchanged. The explicit resume
operation releases the wait; recovery state is checked again
before the runner starts, and submit-time fuse checks remain unchanged.

Without venue cash cache, the existing paused-startup rejection remains. Open
reconciliation cases and submitting/uncertain attempts still reject startup.
Stopping/cancelling the warmup drops its worker without releasing durable cash
obligations. Pausing an already trading runner retains the existing drain/exit
behavior; this change only handles a paused process startup.

Release 834ae93 predates this startup fix. Release 9d39bc7 passed paused
production warmup verification (see RELEASES); trading resume and measured
latency improvement remain separate steps.

## Read-only PnL and health audit

`tools/audit_pnl_health.py` is a strictly read-only Python 3 diagnostic script
(stdlib only, `Decimal` arithmetic, SQLite opened with `mode=ro`, no engine
lock, no migrations, no credentials). It queries only public Polymarket read
endpoints (`data-api.polymarket.com/v2/*` with cursor pagination and
`clob.polymarket.com/markets/<condition_id>`). Failed market lookups stay
explicitly marked as `unknown` rather than being priced at zero.

```bash
# 1. Full ledger PnL, price-bucket breakdown, adverse-selection and redeemable audit
#    (reads POLYCOPY_DB_PATH from /etc/polycopy-engine/persistent-public.env by default)
python3 tools/audit_pnl_health.py ledger

# 2. Offline ledger-only check against a specific copy (zero HTTP requests)
python3 tools/audit_pnl_health.py ledger --db /path/to/copy.sqlite --offline

# 3. Time-bounded or JSON output
python3 tools/audit_pnl_health.py ledger --since 2026-11-19T00:00:00Z --json

# 4. Leader public first-BUY history backtest (fixed shares vs fixed USDC)
python3 tools/audit_pnl_health.py leader-history --leader leader-new --thresholds 0,500,1000,2000,3000
# 5. Same for any public address; --max-markets 0 settles every market
python3 tools/audit_pnl_health.py leader-history --address 0x... --fixed-usdc 5 --trade-pages 20 --max-markets 0
```

`leader-history` settles each first BUY from `clob.polymarket.com/markets/<condition_id>`
(winner flag), never from `/v2/positions`. The positions listing is ranked by
PnL and truncated, so for high-frequency leaders the losing positions fall off
the end and a positions-based backtest reports a near-100% win rate (OBS-02).
The report header states how many markets were settled (`conditions sampled
x/y`), unresolved markets and lookup errors; failed lookups are excluded, not
counted as losses. `SAMPLED` means a deterministic SHA-256 subset was used
(default 3000 markets); `TRUNCATED` means `--trade-pages` ran out, so older
history and the true first BUY on a token may be missing.

Offline verification: `python3 -m unittest discover -s tools -p 'test_audit_pnl_health.py'`.
