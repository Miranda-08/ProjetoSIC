# Validation guide: check every step before the defence

This guide lets you rehearse, on your own machine and before you submit, what the teaching team does with your submission. Work through it in order. Each step says what to run, what you must see, which file to keep as evidence, and what to look at if it fails. A step that passes here and fails at the defence is nearly always caused by something that was left over on your machine: a volume, a token, a file that is not in the archive. The first rule of this guide is therefore to **work from a clean copy**.

Plan about 90 minutes for the first complete pass, and 30 minutes for each repetition after a change. Do the whole pass again after your last change to the code.

## 0. What will be done with your submission

| Stage | What the teaching team does | Steps of this guide |
|---|---|---|
| 1. The archive | Opens `SIC_Nazare_<numbers>.zip` and checks the layout of section 7 of the handout, that no credential is inside, that `report.pdf` has at most 8 pages, that `dashboard/nazare.json` is a dashboard with four panels that carry a query, and that `compose.yaml` does not give a container control of the host | V1 |
| 2. The engine | Runs your `scoring_engine/core.py` and `engine.py` without Docker, on seeds you have not seen, with crashes at several moments | V2 |
| 3. The platform | From a clean clone: creates the token, runs `docker compose up -d --build`, waits for the set-up jobs, runs a heat with a seed announced at that moment, runs `verify` | V3 to V6 |
| 4. A disturbance | Kills the engine (or stops InfluxDB, or resets the offsets) while a heat is running | V7 |
| 5. Questions | Individual questions on the code and on the Design Decision Register | V9 |

Two facts that shape the rehearsal:

* The simulator, the `verify` job and `scripts/make_token.py` may be **replaced by the teaching team's copies** before your stack is started. Do not rely on changes you made to them.
* The defence has no second chance for a manual step: the platform must come up with the token and `docker compose up -d --build`, and nothing else (section 3.2 of the handout).

## 1. Prepare the rehearsal

**1.1 Tools.** Docker Desktop (Windows, macOS) or Docker Engine with the compose plugin (Linux), running; Python 3.9 or later for the steps that run without Docker. Check:

```
docker --version
docker compose version
python --version          # Windows: py --version      macOS / Linux: python3 --version
```

**1.2 Free ports.** The stack publishes `9094` (Kafka), `8181` (InfluxDB), `8888` (Explorer) and `3000` (Grafana) on `127.0.0.1`. Nothing else may use them, and a stack of an earlier attempt must be stopped (`docker compose down`).

```
# Windows PowerShell
Get-NetTCPConnection -LocalPort 9094,8181,8888,3000 -State Listen -ErrorAction SilentlyContinue
# macOS / Linux
lsof -nP -iTCP:9094 -iTCP:8181 -iTCP:8888 -iTCP:3000 -sTCP:LISTEN
```

Expected: no output.

**1.3 A clean copy.** Do not rehearse in the folder where you work. Build the archive exactly as you will submit it, unpack it into a new folder, and work there for V3 to V8:

```
# the archive you intend to submit (section 7 of the handout), then:
# Windows PowerShell
Expand-Archive .\SIC_Nazare_<numbers>.zip -DestinationPath $env:TEMP\rehearsal
cd $env:TEMP\rehearsal            # if the archive has one top-level folder, go into it
# macOS / Linux
unzip SIC_Nazare_<numbers>.zip -d /tmp/rehearsal && cd /tmp/rehearsal
```

The folder you are in must contain `compose.yaml`. If something is missing here but present in your working folder, you have found a defect of your archive, which is the purpose of the exercise.

**1.4 Evidence.** Keep the outputs of this guide in `evidence/` (names are suggested in each step). Two rules: never put `token.env`, `secrets/admin-token.json` or a token in it, and never store the output of `docker compose config` there, because it prints the values of `token.env`. A submission that contains a credential loses the marks of decision D13.

---

## V1. The archive (before anything runs)

Run these in the clean copy of 1.3.

**V1.1 Layout.** Every file of section 7 must be present.

```
# Windows PowerShell
$req = 'compose.yaml','telegraf/ingest.conf','telegraf/edge.conf','scoring_engine/core.py','scoring_engine/engine.py',
       'scoring_engine/main.py','scoring_engine/Dockerfile','scoring_engine/requirements.txt','scripts/setup/setup.sh',
       'dashboard/nazare.json','dashboard/queries.sql','report.pdf','README.md'
$req | Where-Object { -not (Test-Path $_) }        # prints the missing files
(Get-ChildItem evidence -Recurse -File).Count      # evidence/ must not be empty

# macOS / Linux
for f in compose.yaml telegraf/ingest.conf telegraf/edge.conf scoring_engine/core.py scoring_engine/engine.py \
         scoring_engine/main.py scoring_engine/Dockerfile scoring_engine/requirements.txt scripts/setup/setup.sh \
         dashboard/nazare.json dashboard/queries.sql report.pdf README.md; do [ -e "$f" ] || echo "MISSING $f"; done
find evidence -type f | wc -l
```

Expected: nothing is missing, and `evidence/` holds files.

**V1.2 No credential, no clutter.** Neither the token files nor a token text may be in the archive, nor virtual environments or caches.

```
# Windows PowerShell
Test-Path token.env, secrets\admin-token.json                     # both must be False in the clean copy
Get-ChildItem -Recurse -File | Select-String -Pattern 'apiv3_[A-Za-z0-9_-]{20,}' -List
Get-ChildItem -Recurse -Directory -Force | Where-Object { $_.Name -in '__pycache__','.venv','venv','node_modules','.git' }

# macOS / Linux
ls token.env secrets/admin-token.json 2>&1                        # both must say "No such file"
grep -rEl 'apiv3_[A-Za-z0-9_-]{20,}' . 
find . -type d \( -name __pycache__ -o -name .venv -o -name venv -o -name node_modules -o -name .git \)
```

Expected: no token file, no match, no folder. If `token.env` or `secrets/admin-token.json` is in the archive, remove it and build the archive again; also look at your `evidence/` files for a pasted token.

**V1.3 The report.** `report.pdf` has at most 8 pages: open it, or run `python -c "from pypdf import PdfReader; print(len(PdfReader('report.pdf').pages))"` (needs `pip install pypdf`).

**V1.4 The dashboard is a file.** `dashboard/nazare.json` must be valid JSON, have the uid `nazare-heat`, and have at least four panels that carry a query.

```
python -c "import json; d=json.load(open('dashboard/nazare.json')); p=d['panels']; print(d.get('uid'), len(p), sum(1 for x in p if any(t.get('rawSql') or t.get('query') or t.get('expr') for t in x.get('targets', []))))"
```

Expected: `nazare-heat N M` with `M` at least 4. (On Windows use `py` or `python`; on macOS and Linux `python3`.)

**V1.5 `compose.yaml` is self-contained and harmless.**

```
# Windows PowerShell
Select-String -Path compose.yaml -Pattern 'privileged|docker\.sock|network_mode|pid:|cap_add|devices:|\.\./'
# macOS / Linux
grep -nE 'privileged|docker\.sock|network_mode|pid:|cap_add|devices:|\.\./' compose.yaml
```

Expected: no output. A `../` in a `build:` or `context:` line means that something is built from outside the project, which does not exist in the teaching team's copy of your project. A mount of a host folder outside the project, the Docker socket or `privileged: true` are reasons for the teaching team not to start your stack.

**V1.6 Line endings.** A shell script with CRLF endings fails inside a container with a misleading error.

```
# Windows PowerShell:  must print False
(Get-Content scripts/setup/setup.sh -Raw) -match "`r"
# macOS / Linux:       must print 0
grep -c $'\r' scripts/setup/setup.sh
```

Evidence to keep: a short `evidence/V1_package.txt` with the outputs of V1.1 to V1.6.

---

## V2. The engine without Docker (Part B)

Run from the `scoring_engine` folder of the clean copy.

**V2.1 The public tests.**

```
# Windows PowerShell:   py -m unittest discover -s tests -v
# macOS / Linux:        python3 -m unittest discover -s tests -v
# no local Python (from the folder that contains compose.yaml; PowerShell form, on macOS/Linux use "$PWD:/work"):
docker run --rm -v "${PWD}:/work" -w /work/scoring_engine python:3.11-slim python -m unittest discover -s tests -v
```

Expected: every test passes (checkpoint B). The last test replays the heat after crashes at three moments, once with the partitions far apart in event time.

**V2.2 Seeds and crash points you have not seen.** The public tests use one seed (2026). The engine check of the teaching team uses other seeds, changes the interleaving of the partitions, and restarts your engine from its committed offsets at several moments. `tests/check_other_seeds.py` does the same kind of check with seeds that are not the ones of the defence:

```
# from the scoring_engine folder
# Windows PowerShell:   py tests/check_other_seeds.py
# macOS / Linux:        python3 tests/check_other_seeds.py
# more seeds:           py tests/check_other_seeds.py --seeds 3,18,1234,555,9
```

Expected: `all runs passed`. Each line is one run (a seed, with no crash and with a crash early, in the middle and late), and a failing line names what is wrong: `leaderboard`, `window counts`, `late readings`, `conservation` (counted + late must equal the readings sent) or `silent athlete` (an athlete without readings in a window must still produce a row with `count = 0`).

How to read a failure:

| Wrong | Look at |
|---|---|
| everything fails for one seed only | something in your code depends on the public data (a constant, an athlete name, a window index) |
| `window counts` and `late readings` fail only in runs with a crash | what is kept as state and what is committed: offsets must be committed only for what you no longer need (the low-water mark), and a window that was already published must not be counted again after a replay |
| `conservation` fails | a reading is counted twice (duplicates) or never (a window closed too early) |
| `leaderboard` fails | revisions of a ride arriving in any order, `void` rides, ties |

Evidence to keep: `evidence/V2_engine.txt` with the output of V2.1 and V2.2.

---

## V3. Clean start with one command (Part A)

From now on use the clean copy of 1.3, with no stack running. Start from nothing, as the defence does.

```
docker compose down -v            # no error if nothing exists; removes the volumes of an earlier run
```

**V3.1 The token (the only step before the start).**

```
# Windows PowerShell
docker run --rm -v "${PWD}:/work" -w /work python:3.12-slim python scripts/make_token.py
# macOS / Linux
docker run --rm -v "$PWD:/work" -w /work python:3.12-slim python scripts/make_token.py
```

Expected: it prints `Wrote secrets/admin-token.json and token.env`. If it answers `already exists`, a token of an earlier run is there; that is fine if you have just run `docker compose down -v` on a stack that used it, and it is a problem if volumes of that stack still exist (the server adopts the token at its first start). When in doubt: `docker compose down -v`, then `python scripts/make_token.py --force` through the same `docker run` command.

**V3.2 One command.**

```
docker compose up -d --build
```

Expected: it returns without an error. The first build takes several minutes (images are downloaded). Then:

```
docker compose ps -a
```

| What | Expected |
|---|---|
| `kafka-init`, `influxdb3-init`, `alarms-init` | `exited (0)` (`alarms-init` needs internet access to fetch the plugins; allow up to a few minutes) |
| `kafka`, `influxdb3-core`, `scoring-engine`, `telegraf-ingest`, `telegraf-edge`, `grafana`, `webhook`, `influxdb3-explorer` | `running` (no container restarting) |

If a job failed, `docker compose logs <job>` says why. If a service is restarting, `docker compose logs <service>`.

**V3.3 Start it twice.** The set-up jobs run again at every `docker compose up`, and a job that fails the second time ("already exists") breaks the one-command start.

```
docker compose up -d
docker compose ps -a
```

Expected: the three jobs are `exited (0)` again.

**V3.4 The isolation probe (checkpoint A).**

```
docker compose --profile tools run --rm probe
```

Expected: every line says `as_designed: true`. Keep the report: `evidence/A_probe.json`. A line that says `false` means that a service is on a network it should not be on (or is missing from one it needs): fix the zones of `compose.yaml` (D8).

Evidence to keep: `evidence/V3_ps.txt` (the output of `docker compose ps -a`, twice), `evidence/A_probe.json`.

---

## V4. Everything that must exist after the start (section 3.2)

With the stack from V3, and **before** any heat.

**V4.1 Topics.** Eight topics.

```
docker compose exec -T kafka kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Expected: `nazare.athlete.telemetry`, `nazare.buoy.conditions`, `nazare.ride.events`, `nazare.heat.control`, `nazare.metrics.window`, `nazare.telemetry.late`, `nazare.leaderboard`, `nazare.platform.metrics`.

**V4.2 Database and tables.**

```
docker compose exec -T influxdb3-core influxdb3 query --database nazare "SHOW TABLES"
```

Expected: the tables that your alarms watch (`athlete_telemetry`, `athlete_window`, `buoy_conditions`) exist, still empty. The other measurements of section 4.4 appear with the first write.

**V4.3 Alarms.** The job log shows the plugin packages installed and the triggers created, without `FAILED`.

```
docker compose logs alarms-init
```

Expected: a line per step; no error. Read it: it is the evidence that the three triggers of section 4.5 exist.

**V4.4 Grafana.** Open <http://localhost:3000>. Expected: it opens **without a login** on the dashboard "Nazare heat - live", with your four panels and no data yet. A shell check:

```
# Windows PowerShell:  curl.exe -s http://localhost:3000/api/health
# macOS / Linux:       curl -s http://localhost:3000/api/health
```

Expected: `"database": "ok"`. If the dashboard is missing, `docker compose logs grafana` (look for `provisioning`) and V1.4.

**V4.5 Explorer** (optional, for your own queries): <http://localhost:8888>, paste the token from `token.env`, choose the database `nazare`.

Evidence to keep: `evidence/V4_setup.txt` (the outputs of V4.1 to V4.3) and a screenshot of the empty dashboard.

---

## V5. A heat with a seed you do not know (Part C)

At the defence the teaching team announces the seed. Use one that is not 2026, for example 11, and repeat with a second one. The **same seed and the same heat length** must be given to the simulator and to `verify`. **One heat per platform:** `verify` expects exactly one heat in Kafka and in InfluxDB, so a second heat (another seed, or the same one again) needs a fresh platform: `docker compose down -v`, then V3.1 and V3.2 again.

**V5.1 Run the heat.**

```
docker compose --profile run run --rm simulator --seed 11 --heat-minutes 10 --speedup 4
```

Expected: the simulator waits about 10 s, then publishes for about 2.5 minutes (10 minutes of event time at `--speedup 4`), and ends with a message count and without an error.

**V5.2 Verify.**

```
docker compose --profile tools run --rm verify --seed 11 --heat-minutes 10
```

Then read the exit code: PowerShell `$LASTEXITCODE`, macOS and Linux `echo $?`. It is `0` if and only if every hard check passed.

Expected: `[PASS]` for K1 to K4 and I1 to I3. If the heat has just ended, the last windows and the last writes still have to arrive: wait one or two minutes and run `verify` again before you conclude that something is wrong (the teaching team does the same, for up to three minutes).

| Check | What it compares | If it fails, look at |
|---|---|---|
| K1 | the final leaderboard topic against the expected standings | `nazare.leaderboard` (key, rank, revisions, `void` rides), the engine log |
| K2 | the counted readings per window | window arithmetic (epoch-aligned), duplicates, allowed lateness |
| K3 | the set of late readings | the watermark: minimum over partitions, idle rule, buoy as a clock |
| K4 | counted + late = readings sent (conservation, in Kafka) | a reading counted twice or lost |
| I1 | rows in `athlete_telemetry` = unique readings sent | `telegraf/ingest.conf` (timestamp from `ts`, tags, one input per topic), `docker compose logs telegraf-ingest` |
| I2 | conservation in InfluxDB | the same, for `athlete_window` and `late_event` |
| I3 | the latest leaderboard row per athlete in InfluxDB | the field names (`pos`, not `rank`), arrival time as timestamp |
| A1, A2, A3 | the webhook received the three alerts (soft) | V6 |
| G1 | Grafana has the dashboard with at least four panels with a query (soft) | V4.4 |

Two messages that are not about your pipeline: `No heat_start message found` means that no heat has been run on this Kafka yet (or you changed the heat length), and `INFLUX3_TOKEN is not set` means that `token.env` is missing.

Evidence to keep: `evidence/V5_verify_seed11.txt` (the complete output) and the exit code written at the end of the file.

---

## V6. Alarms, dashboard and platform metrics (Parts A and D)

Right after the heat of V5.

**V6.1 Alarms reached the webhook.**

```
docker compose logs webhook
```

Expected: alerts for the silent athlete (`signal_lost`), for heart rates above 185 bpm for ten consecutive readings (`hr_critical`) and for the wave height above 8 m (`hs_advisory`). `verify` checks A1 to A3 on the same data. These are soft checks, but the defence asks you what the plugin sent: look at one payload and be able to say what it contains and why an alert can repeat.

**V6.2 The dashboard shows data.** Reload <http://localhost:3000>. Expected: the leaderboard (one row per athlete, latest state only), the heart rate of one selected athlete, the wave height, the late events per athlete. If a panel says "No data":

1. Look at the time picker: the heat happened when you ran the simulator, and the panels follow the picker. Widen it (for example the last 3 hours).
2. Copy the SQL of the panel into Explorer (without Grafana macros such as `$__timeFilter(time)`) and see whether it returns rows.
3. If the SQL is right and the panel is not, rebuild the panel in Grafana, export the dashboard as JSON **without** the option that replaces the data source by a variable, and replace `dashboard/nazare.json` by the export. The file, not the screen, is what is delivered. Then redo V3.

**V6.3 Platform metrics.** `telegraf-edge` publishes the agent's own metrics through Kafka and `telegraf-ingest` writes them.

```
docker compose exec -T kafka kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic nazare.platform.metrics --from-beginning --timeout-ms 10000 --max-messages 3
docker compose exec -T influxdb3-core influxdb3 query --database nazare "SHOW TABLES"
```

Expected: messages in the topic, and `internal_*` tables next to the six measurements of section 4.4 (`athlete_telemetry`, `buoy_conditions`, `ride_score`, `athlete_window`, `late_event`, `leaderboard`).

Evidence to keep: `evidence/V6_webhook.txt` and a screenshot of the dashboard with data.

---

## V7. Disturbances (Part E, and the defence)

The teaching team disturbs the platform while a heat is running. Rehearse each disturbance with a new heat and `verify` after it. Use two terminals: the first runs the simulator, the second does the disturbance. Every heat needs a fresh platform (`verify` expects one heat only): before V7.1 and before V7.2 do `docker compose down -v`, create the token (V3.1) and start (V3.2) again. V7.3 is the exception: it works on the heat that is already in the platform, for example the one of V5.

**V7.1 The engine is killed in the middle of the heat (E1).**

```
# terminal 1
docker compose --profile run run --rm simulator --seed 12 --heat-minutes 10 --speedup 4
# terminal 2, about 60 seconds after the simulator has started
docker compose kill scoring-engine
# wait 10 seconds
docker compose start scoring-engine         # not needed if your restart policy has already restarted it
```

Then `docker compose --profile tools run --rm verify --seed 12 --heat-minutes 10` (after the usual wait). Expected: all hard checks pass. Explain from `docker compose logs scoring-engine` which input was replayed after the restart and why no reading was counted twice (the committed offsets, the registry of closed windows, the bitmask).

**V7.2 InfluxDB is stopped for 60 seconds (E2).** Same as V7.1 with `docker compose stop influxdb3-core` and, 60 seconds later, `docker compose start influxdb3-core`. Expected: I1 to I3 pass; you can say what Telegraf did with the metrics and with the Kafka acknowledgements meanwhile (it did not acknowledge what it could not write, so Kafka redelivers).

**V7.3 The offsets are reset (E3).** After a heat and a passing `verify` (no new heat is needed), with the engine stopped, reset its group to the beginning of the telemetry topic, start it, and compare:

```
docker compose stop scoring-engine
docker compose exec kafka kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group scoring-engine --topic nazare.athlete.telemetry --reset-offsets --to-earliest --execute
docker compose start scoring-engine
```

Expected: after the engine has caught up, `verify` gives the same result as before the reset.

Evidence to keep: `evidence/E1...` to `E3...` with the commands, the relevant log lines and the output of `verify`, with the hypothesis written **before** each run (Part E of the handout).

---

## V8. The last rehearsal: from the archive, on a second platform

**V8.1** After your last change: build the archive again, unpack it in a new folder (1.3), run `docker compose down -v` in your old folder so that no volume or container name is shared, and repeat V3, V4, V5 and V6 in the new folder. Nothing may be fixed by hand during this pass. If something has to be, fix it in the project and start again from V1.

**V8.2 The other platforms.** The assessment of Part A includes that the instructions work on more than one platform. If you can, repeat V3 to V5 on the second system of your pair (Windows, macOS or Linux). Otherwise read your `README.md` as a stranger would, once for each of the three platforms: the token command, the line-ending rule, the paths and the quoting of every command must be right for each.

**V8.3 Resources.** If containers are killed (exit code 137) or Kafka restarts during a heat, Docker has too little memory: raise it in the settings of Docker Desktop. The platform was sized for a laptop with 8 GB.

---

## V9. Be ready for the defence

The defence takes 15 minutes per pair.

**Before the slot.** The images are built or pulled on the machine you will use (`docker compose build`, `docker compose pull`); you are on a network that reaches GitHub (`alarms-init` downloads the plugins); the ports of 1.2 are free; no stack is running; the repository is a clean clone (V8.1).

**During the slot** (section 8 of the handout):

1. `docker compose down -v`, the token, `docker compose up -d --build`. The instructor opens Grafana and looks at the dashboard and the alarm triggers. You may not do anything else by hand.
2. The instructor announces a seed. You run the heat with `--speedup 4`, then `verify`.
3. The instructor disturbs the platform during a heat (V7).
4. Each of you answers questions on any part of the code and of the register.

**Questions you must be able to answer** (try them aloud, one student asking the other):

* Show a reading that is counted, one that is a duplicate and one that is late. What does `late` depend on?
* What is committed to Kafka and why is it not the offset you have read? What happens if two engines run in the same consumer group?
* Why is the leaderboard topic compacted and the telemetry topic not?
* Why is the watermark the minimum over the partitions and not the maximum? What would happen if the only athlete of a partition were silent for 45 s?
* Why is an alarm on the latest heart rate wrong, and how does your trigger count consecutive readings?
* Which of your set-up steps are idempotent, and how do you know? What does the token have to do with `docker compose down -v`?
* Walk through every line of the commit logic of `main.py`.
* For each of the thirteen decisions: the alternative you considered, the reason, the source, and the evidence in `evidence/`.

---

## Checklist (one page)

Tick every row after the **last** change to the project, in the clean copy.

| # | Check | Passes when | Evidence |
|---|---|---|---|
| V1.1 | layout | no missing file, `evidence/` not empty | `V1_package.txt` |
| V1.2 | credentials, clutter | no token file, no token text, no cache folder | `V1_package.txt` |
| V1.3 | report | at most 8 pages | |
| V1.4 | dashboard file | uid `nazare-heat`, at least 4 panels with a query | `V1_package.txt` |
| V1.5 | compose | no `../`, `privileged`, socket, host namespace | `V1_package.txt` |
| V1.6 | line endings | LF in `setup.sh` | `V1_package.txt` |
| V2.1 | public tests | all pass | `V2_engine.txt` |
| V2.2 | other seeds | `all runs passed` | `V2_engine.txt` |
| V3.1 | token | created in one command | |
| V3.2 | one command | the three jobs `exited (0)`, services `running` | `V3_ps.txt` |
| V3.3 | start twice | the three jobs `exited (0)` again | `V3_ps.txt` |
| V3.4 | probe | all `as_designed: true` | `A_probe.json` |
| V4 | set-up as code | eight topics, tables, triggers in the job log, Grafana without login | `V4_setup.txt` |
| V5 | verify, seed not 2026 | K1 to K4 and I1 to I3 pass, exit code 0 | `V5_verify_seed11.txt` |
| V5 | verify, a second seed (fresh platform) | the same | |
| V6.1 | alarms | the webhook shows the three alerts | `V6_webhook.txt` |
| V6.2 | dashboard | four panels with data | screenshot |
| V6.3 | platform metrics | topic and `internal_*` tables | |
| V7.1 | engine killed | verify passes, you can explain the replay | `E1...` |
| V7.2 | InfluxDB stopped | I1 to I3 pass, you can explain Telegraf | `E2...` |
| V7.3 | offsets reset | same result after the replay | `E3...` |
| V8.1 | from the archive | V3 to V6 repeated without a manual fix | |
| V9 | defence | images built, network, ports, questions rehearsed | |

## Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| `secrets/admin-token.json already exists` | a token of an earlier run | normal if the stack is new; with old volumes: `docker compose down -v`, then run the token command with `--force` |
| 401 errors from Telegraf, `verify` or Grafana | the token in `token.env` is not the one the server adopted at its first start | `docker compose down -v`, new token, start again |
| a `*-init` job `exited (1)` | the job log | `docker compose logs <job>`; a step that fails when it runs a second time is not idempotent |
| `alarms-init` fails or is very slow | no internet access to GitHub, or a package install error | the log says which; use another network; the rest of the platform does not need it |
| the probe says `as_designed: false` | wrong or missing network for a service | `compose.yaml` zones (D8) |
| `No heat_start message found` | no heat has run, or the heat length differs from `--heat-minutes` | run the simulator; use the same `--seed` and `--heat-minutes` in both |
| K1 to K4 fail only just after the heat | the last windows have not been published yet | wait one or two minutes and run `verify` again |
| K1 to K4 fail after a crash only | state and commit logic of the engine | V2.2, then `docker compose logs scoring-engine` |
| I1 to I3 fail, K1 to K4 pass | ingestion (`telegraf/ingest.conf`) or the database | `docker compose logs telegraf-ingest`; query the table in Explorer |
| a panel says "No data" | the time picker, or the panel's query | V6.2 |
| Grafana asks for a login or shows no dashboard | provisioning | `docker compose logs grafana`; V1.4; the dashboard folder must be mounted |
| a shell script fails with a strange `not found` | CRLF line endings | V1.6 and `.gitattributes` |
| Kafka or another container restarts, exit 137 | not enough memory for Docker | V8.3 |
| everything passes in your folder and fails in the clean copy | a file that is not in the archive, or a leftover volume | compare with V1.1; `docker compose down -v` |
