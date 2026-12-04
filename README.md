# BybitFlow

**A self-hosted research desk for crypto perpetual futures, with a local dashboard and Discord alerts.**

BybitFlow watches public market data from Binance, Bybit and OKX, studies order flow and price structure, and posts confirmed LONG and SHORT setups to Discord. Each setup card has an entry zone, stop loss, target, entry deadline and expected holding time. BybitFlow then follows every published setup and reports how it actually played out.

BybitFlow does not place orders or connect to trading accounts. Its scores are research measures, not win probabilities, and nothing it posts is financial advice.

## Features

- **Three exchanges**: public REST and WebSocket feeds from Binance, Bybit and OKX, with automatic or fixed venue selection.
- **Setup research**: intraday and swing setups that must pass structure, flow, liquidity, freshness and risk checks before they are posted.
- **Discord alerts**: one channel for setups and their results, a second for monitoring notices. When a target or stop is reached, the original card is updated.
- **Local dashboard**: password-protected, showing feed health, clock, storage and alert delivery.
- **Managed storage**: retention runs automatically within a disk budget you choose, and never deletes saved plans, outcomes or models.
- **Optional machine learning**: collects labelled outcomes and trains models once enough complete data exists. Models are advisory and cannot change the trading rules.

## Requirements

- Git, and Docker with the Compose plugin (Docker Desktop or Docker Engine on Linux)
- Network access to the public exchange APIs
- Two Discord channel webhooks
- About 4 GB of memory and two CPUs for the main service, plus 2 GB for the optional trainer

No exchange API keys or paid data subscriptions are needed.

## Get started

**1. Clone and create your settings file**

```sh
git clone https://github.com/0xAldoLim/bybitflow.git
cd bybitflow
cp .env.example .env
```

On Windows PowerShell, use `Copy-Item .env.example .env` instead of `cp`.

**2. Add a dashboard password and your Discord webhooks**

Edit `.env`:

```dotenv
FLOW_ADMIN_TOKEN=a-long-random-password
FLOW_RESEARCH_WEBHOOK=https://discord.com/api/webhooks/...   # setups and results
FLOW_MONITORING_WEBHOOK=https://discord.com/api/webhooks/... # monitoring notices
FLOW_SCAN_ENABLED=true
FLOW_RESEARCH_ALERTS=true
```

Webhook URLs work like passwords, so keep `.env` private. Storage defaults to a 10 GB budget (`FLOW_MAX_STORAGE_GB`). Every other setting is described in the [configuration reference](docs/USER_RUNBOOK.md#configuration).

**3. Start it**

```sh
docker compose --profile ml up -d --build
```

Leave out `--profile ml` if you do not want the machine-learning trainer.

**4. Open the dashboard**

Go to [http://127.0.0.1:8000](http://127.0.0.1:8000) and sign in with the username `research` and your `FLOW_ADMIN_TOKEN`.

**5. Check everything is healthy**

```sh
docker compose exec desk bybit-flow doctor
docker compose exec desk bybit-flow test-discord
```

The Discord test posts a clearly labelled connection test, not a trade setup.

## Everyday commands

Run these from the project folder.

| To | Run |
| --- | --- |
| Start or resume | `docker compose --profile ml up -d` |
| Stop and keep all data | `docker compose --profile ml stop` |
| See container status | `docker compose --profile ml ps` |
| Follow logs | `docker compose --profile ml logs --tail 100 -f` |
| Check feeds and health | `docker compose exec desk bybit-flow doctor` |
| See why setups did or did not qualify | `docker compose exec desk bybit-flow signals status` |
| See how posted setups ended, by grade | `docker compose exec desk bybit-flow scorecard` |
| Check machine-learning progress | `docker compose exec trainer bybit-flow ml status` |
| Check storage | `docker compose exec desk bybit-flow storage status` |

Never use `docker compose down -v`: it deletes the saved data volume.

## Reading the alerts

| Horizon | Expected holding time | Posted to Discord |
| --- | --- | --- |
| Short intraday | 15 minutes to 2 hours | Yes |
| Core intraday | 1 to 4 hours | Yes |
| Swing | 4 to 48 hours | Yes |
| Extended swing | 2 to 7 days | No, research only |

Grades run from SSS to F, but every grade has already passed the required checks. There is no fixed number of alerts per day: a healthy desk can go quiet when nothing qualifies. After a restart, expect a warm-up while fresh market data accumulates. See [scoring](docs/SCORING.md) for how grades are calculated.

## Troubleshooting

| Problem | What to check |
| --- | --- |
| Clock drift warnings | Sync your computer's clock (on Windows: Settings, Time & language, Date & time, Sync now), then run `doctor` again. |
| Dashboard will not open | Make sure Docker is running, start the services, and check the logs. |
| Sign-in fails | Use the username `research` and your `FLOW_ADMIN_TOKEN`. After changing `.env`, run `docker compose up -d` again. |
| No new setups | Run `signals status` to see warm-up progress and why candidates were rejected. |
| Disk space warnings | Run `storage status`, then `storage cleanup --dry-run` to preview what can be freed. |
| Feeds fail but exchange websites work | Test from inside the container with `bybit-flow test-market --exchange binance`. |
| Gaps after sleep or reboot | Continuous recording needs the computer awake and Docker running. |

The [operator guide](docs/USER_RUNBOOK.md#troubleshooting) covers recovery in detail. When reporting a bug, include the version and redacted diagnostics. Never share `.env`, passwords or webhook URLs.

## Updating

Back up first (see the [backup guide](docs/USER_RUNBOOK.md#backups)), then:

```sh
git pull --ff-only origin main
docker compose --profile ml up -d --build
docker compose exec desk bybit-flow doctor
```

## Documentation

- [Operator guide](docs/USER_RUNBOOK.md): configuration, recovery and troubleshooting
- [Acceptance test](docs/ACCEPTANCE.md): which entry rules are proven, and how that is tested
- [Scoring](docs/SCORING.md) and [machine-learning research](docs/ML_RESEARCH.md)
- [Operations](docs/OPERATIONS.md) and [deployment](docs/DEPLOYMENT.md)
- [Architecture](docs/SELF_HOSTED_ORDERFLOW.md) and [exchange adapters](docs/MULTI_EXCHANGE.md)
- [Release notes](docs/RELEASE_NOTES.md): version history and research limits
- [Contributing](CONTRIBUTING.md)

## License

[MIT](LICENSE). Exchange data and third-party dependencies remain subject to their own terms.
