# Assignment – Real-Time Telemetry for a Big-Wave Surfing Competition in Nazaré

**All assignments must be uploaded to Inforestudante within a single .zip archive during the submission window established by the professors.**
---

## 1. Context and aims

Praia do Norte in Nazaré is one of the few places where waves above 20 m are ridden in organised competition. A heat of such a competition generates three kinds of data at once: continuous telemetry from the athletes' wearable devices, measurements from an anchored wave buoy, and discrete scores from a panel of judges. Spectators, the safety team and the broadcast crew need three different views of the same data within seconds: a live leaderboard, an aggregate picture of each athlete's effort, and an alarm when an athlete or the sea state becomes dangerous.

In this assignment you build and operate the data platform of such a heat. A **stream-processing tier** that you write sits between Kafka and InfluxDB. It must give the correct answer when messages arrive late, out of order, twice, or not at all, and when one of its own components is killed.

In this assigment you will be able to:

1. Deploy a multi-service Kafka and TICK stack with Docker Compose on any of the three desktop platforms (macOS, Linux, Windows), using separate network zones and no credentials in source control;
2. Design Kafka topics (keys, partitions, retention and compaction) from the access pattern of the data rather than from defaults;
3. Implement an event-time stream processor with a watermark, allowed lateness and a side output for late data;
4. Make a stateful consumer safe under at-least-once delivery, and demonstrate it by experiment;
5. Connect heterogeneous data to InfluxDB 3 with Telegraf and reason about series identity, timestamps and overwrite semantics;
6. Configure threshold alarms with the InfluxDB 3 Processing Engine and explain why absence of data needs a separate mechanism;
7. Justify each architectural decision with a peer-reviewed source and verify it with evidence;
8. Describe the whole platform as code (containers, database, alarms, dashboard), so that a single command reproduces it on a clean machine.

## 2. The scenario

All values in this assignment are **synthetic**. The competition rules are a simplified, fictional version of the rules of big-wave events. Numbers such as heart rates, wave heights and speeds are plausible but carry no empirical claim.

* A **heat** lasts 10 minutes (it can be shortened for testing) and has **eight athletes**, `a01` to `a08`.
* Each athlete wears a device that reports **speed, heart rate, acceleration and position twice per second** (2 Hz), with the event time stamped by the device.
* A **wave buoy** (`b01`) reports significant wave height (`hs_m`), peak period, wind and water temperature every 5 s. It keeps reporting after the heat has ended.
* After each **ride**, the judges publish a score between 0.0 and 10.0. Scores are carried as integers in tenths (`score_x10`, 84 means 8.4). A judge may later **revise** a ride (a new revision number `rev`) or declare it **void**. A void ride counts as zero.
* An athlete's **total** is the sum of the **two highest valid final ride scores** of the heat. Ranking order --> total, then the best single ride, then the athlete identifier.
* Networks are imperfect. Some telemetry messages arrive a few seconds late, a few arrive almost a minute late, some are delivered twice, and one athlete's device loses its signal for 45 seconds. Revisions of a score can overtake each other on the way.

The simulator produces one complete heat deterministically from a **seed**. The same seed always yields the same heat. The reference results for the public seed `2026` can therefore be computed independently of your pipeline, and the verification tool in `scripts/verify` does so. At the defence the heat is generated from a seed you have not seen, which makes hard-coding not possible.

## 3. Architecture

![Figure 1. Containers, network zones and data flow](figures/fig1_architecture.png)

*Figure 1. Target architecture. Red outline: components you build or complete. Dashed boxes are test, verification or set-up jobs.*

* **Field zone.** The only place where untrusted producers live. A producer can reach the broker and nothing else.
* **Stream zone.** Kafka, the scoring engine and the Telegraf agents.
* **Storage zone.** InfluxDB, Explorer, Grafana, the webhook that stands in for a notification service, and the two set-up jobs of section 3.2. No producer can reach it.
* Kafka belongs to the field and stream zones; `telegraf-ingest` belongs to the stream and storage zones. Which other service belongs where is part of your design (decision D8).

The platform builds on the one used during the PLS, namely: Kafka 4.0 in KRaft mode (single node), InfluxDB 3 Core 3.12, Telegraf 1.40, Python 3.11 with `kafka-python` 2.3.1. Grafana 12.4 shows the dashboard of this assignment (section 4.6), and InfluxDB 3 Explorer is available for ad-hoc queries. 

### 3.1 Container images and versions

Use exactly these versions. They are the ones the handout, the starter `compose.yaml` and the reference results were prepared with.

| Service | Image and version | Notes |
|---|---|---|
| `kafka`, `kafka-init` | `bitnamilegacy/kafka:4.0.0-debian-12-r10` | Apache Kafka 4.0.0, KRaft, single node. Provided in `compose.yaml` |
| `influxdb3-core` | `influxdb:3.12-core` | InfluxDB 3 Core 3.12. Provided |
| `influxdb3-explorer` | `influxdata/influxdb3-ui:1.11.0` | InfluxDB 3 Explorer 1.11.0, for ad-hoc queries. Provided |
| `grafana` | `grafana/grafana-oss:12.4.3` | Grafana 12.4.3, the dashboard of section 4.6, configured from files. Provided |
| `influxdb3-init`, `alarms-init` | `influxdb:3.12-core` | Same image as the server, used only for its `influxdb3` command-line client. One-shot jobs. Provided; you complete `alarms-init` (TODO 5) |
| `telegraf-ingest`, `telegraf-edge` | `telegraf:1.40` | Telegraf 1.40. You add these two services (TODO 3) |
| `scoring-engine`, `simulator`, `verify` | built locally from `python:3.11-slim` | Python 3.11 with `kafka-python==2.3.1`. Local tags `nazare-<service>:1.0` |
| `webhook`, `probe` | built locally from `python:3.11-slim` | No additional Python packages |
| token helper (Part A, one-off) | `python:3.12-slim` | Run once with `docker run`|
| Processing Engine plugins (Part D) | `gh:influxdata/notifier/notifier_plugin.py`, `gh:influxdata/threshold_deadman_checks/threshold_deadman_checks_plugin.py` | Downloaded when `alarms-init` creates the triggers. Python packages installed with `influxdb3 install package`: `influxdata-plugin-utils>=0.3.0`, `requests`, `httpx`, `twilio` |

Rules for the report and the defence:

* Image tags are mutable labels, not guarantees. After the first successful run, record what you actually used in `evidence/` (for pulled images, `docker image ls --digests`; for the whole project, `docker compose images`).
* Do not change a version without a reason that you can defend. If you do, write it in the report and repeat the checks of Part C.
* The plugins and the packages above are fetched at run time and are not pinned by the images. Record the versions you obtained.

### 3.2 A self-contained solution

Your submission must bring up the **complete** platform with one command, with no step performed by hand in a user interface or a command line:

```
docker compose up -d --build
```

After the start, the following must exist without any further action: the Kafka topics; the InfluxDB database `nazare` and the tables that the alarms watch; the Processing Engine triggers; the Grafana data source and the dashboard of section 4.6. Three one-shot jobs and one service do this: `kafka-init` (topics), `influxdb3-init` (database and tables), `alarms-init` (plugin packages and triggers) and `grafana` (data source and dashboard read from files at start-up).

The only step that precedes `docker compose up` is the creation of the token (Part A, step 1). It stays outside Compose on purpose: a secret must not be committed to the repository, so it is generated on each machine.

The jobs are run again by every `docker compose up`, therefore each step in them must be **idempotent** (repeating it must not fail and must not duplicate anything).


## 4. Specification

![Figure 2. Scenario data flow](figures/fig2_data_flow.png)

*Figure 2. From the sources of the heat to the InfluxDB tables. Sections 4.1 to 4.4 specify each arrow.*

### 4.1 Messages produced by the simulator

All values are JSON. All `ts` fields are Unix epoch milliseconds (event time).

| Topic | Key | Partitions | Value |
|---|---|---|---|
| `nazare.athlete.telemetry` | `athlete_id` | 4 | `{heat_id, athlete_id, phase, speed_kmh, hr_bpm, accel_g, lat, lon, ts}` |
| `nazare.buoy.conditions` | `buoy_id` | 1 | `{buoy_id, hs_m, tp_s, wind_kn, water_temp_c, ts}` |
| `nazare.ride.events` | `athlete_id` | 2 | `{event:"ride_scored", heat_id, athlete_id, ride_id, rev, status:"valid"\|"void", score_x10, wave_height_m, ts}` – `ts` is the end of the ride |
| `nazare.heat.control` | `heat_id` | 1 | `{event:"heat_start"\|"heat_end", heat_id, ts, heat_end_ts, athletes}` |

### 4.2 Topics produced by your pipeline

| Topic | Key | Partitions | Cleanup | Written by |
|---|---|---|---|---|
| `nazare.metrics.window` | `athlete_id\|window_start` | 4 | compact | scoring engine |
| `nazare.telemetry.late` | `athlete_id\|ts` | 1 | compact | scoring engine |
| `nazare.leaderboard` | `athlete_id` | 1 | compact | scoring engine |
| `nazare.platform.metrics` | host | 1 | delete | telegraf-edge |

The starter `compose.yaml` already creates all eight topics. The partition counts and cleanup policies are given; **justifying them is your task** (D2, D7).

### 4.3 What the scoring engine must publish

* **Leaderboard** (`nazare.leaderboard`). One message per athlete whose standing changed, never the full table: `{heat_id, athlete_id, rank, total_x10, best_x10, rides_counted}`.
* **Windows** (`nazare.metrics.window`). One message per athlete and 30 s tumbling event-time window, published when the window closes: `{heat_id, athlete_id, window_start, window_end, count, speed_mean, speed_max, hr_mean, hr_max, accel_max, mask}`. `mask` is the hexadecimal bitmap of the 500 ms slots that were counted (slot *i* is bit *i*).
* **Silent athlete.** An athlete registered at `heat_start` that sent nothing in a window inside the heat still produces a message, with `count = 0`.
* **Late readings** (`nazare.telemetry.late`). A reading that arrives after its window has closed is not added to any window. It is published as `{heat_id, athlete_id, ts, reason:"late"}`.

Timing rules, all in event time:

* Window start = `ts − ts mod 30 000 ms`; the heat start is aligned to the 30 s grid;
* The **watermark** is the *minimum*, over all active input partitions (telemetry and buoy), of the largest event time seen in that partition. A partition that has caught up with the end of its log and has been silent for 2 s is *idle* and does not hold the watermark back. The watermark never moves backwards;
* A window **closes** when the watermark reaches *window end + 20 s* (allowed lateness);
* The **buoy partition is one of those inputs**, which is how the last windows of a heat can close after the athletes have stopped sending.

![Figure 3. Event-time behaviour of the scoring engine](figures/fig3_event_time.png)

*Figure 3. Event-time semantics. (a) A reading delayed by 10 s is still counted; one delayed by 66 s is late; a redelivered copy is counted once. The real watermark may trail the ideal clock by a few seconds. (b) A silent athlete produces an empty window.*

Delivery rules:

* Every output is deterministic: the same input produces the same key and value;
* The engine commits Kafka offsets **only after its output has been flushed**;
* After a crash the final results must be identical to those of an uninterrupted run (no missing and no double-counted reading).

The skeleton in `scoring_engine/` fixes the class and method signatures. You implement `core.py` and `engine.py`. `main.py` (the Kafka wrapper) is provided: you must read it, understand it and be able to defend each line of the commit logic at the defence.

### 4.4 Measurement contract in InfluxDB (database `nazare`)

| Measurement | Source topic | Tags | Fields | Timestamp |
|---|---|---|---|---|
| `athlete_telemetry` | `nazare.athlete.telemetry` | `athlete_id`, `heat_id`, `phase` | `speed_kmh`, `hr_bpm`, `accel_g`, `lat`, `lon` (float) | `ts` |
| `buoy_conditions` | `nazare.buoy.conditions` | `buoy_id` | `hs_m`, `tp_s`, `wind_kn`, `water_temp_c` | `ts` |
| `ride_score` | `nazare.ride.events` | `athlete_id`, `ride_id` | `rev`, `score_x10` (int), `status` (string), `wave_height_m` | `ts` |
| `athlete_window` | `nazare.metrics.window` | `athlete_id`, `heat_id` | `count` (int), `speed_mean`, `speed_max`, `hr_mean`, `hr_max`, `accel_max` | `window_start` |
| `late_event` | `nazare.telemetry.late` | `athlete_id`, `heat_id` | `reason` (string) | `ts` |
| `leaderboard` | `nazare.leaderboard` | `athlete_id`, `heat_id` | `pos` (int, the rank), `total_x10`, `best_x10`, `rides_counted` | arrival time |
| platform metrics | `nazare.platform.metrics` | (as produced) | (as produced) | (as produced) |

### 4.5 Alarms (InfluxDB 3 Processing Engine, delivered to the webhook)

| Alarm | Condition | Source |
|---|---|---|
| `hr_critical` | heart rate above 185 bpm for ten consecutive readings of one athlete | `athlete_telemetry` |
| `signal_lost` | an athlete with fewer than 20 counted readings in a 30 s window | `athlete_window` |
| `hs_advisory` | significant wave height above 8 m for three consecutive buoy readings | `buoy_conditions` |

You choose the severity levels and message texts. Use the two plugins of PL07 (threshold checks and notifier). The triggers are created by the job `alarms-init`, which runs `scripts/setup/setup.sh alarms` (TODO 5); they are not typed by hand into a running container. The plugin behaviour (payload format, repeated alerts) must be observed by you and documented in the report.

### 4.6 Dashboard

The dashboard is **a file**, not a state of a user interface. It is a Grafana dashboard stored in `dashboard/nazare.json`; the data source and the dashboard provider are provisioned from `grafana/provisioning/` (both provided). When the `grafana` service starts, the dashboard "Nazare heat - live" is there, with no click.

The dashboard must have at least four panels: the current leaderboard (one row per athlete, latest state only); heart rate and 30 s maximum of one selected athlete; significant wave height; the number of late events per athlete. Save the SQL of every panel in `dashboard/queries.sql`.

Work in this order. Prototype the panels in Grafana at http://localhost:3000 (user `admin`; the password is `GRAFANA_ADMIN_PASSWORD`, `nazare-lab` if you did not set it), export the dashboard as JSON **without** the option that replaces the data source by a variable (the reference `nazare-influxdb` must stay), and save it as `dashboard/nazare.json` (TODO 6). The file, not the prototype, is what you deliver: a prototype lives in the volume `grafana-data` and is lost with `docker compose down -v`.

Explorer (http://localhost:8888) is for ad-hoc queries only; use it to try the SQL of a panel before you put it in the dashboard.

## 5. Design Decision Register (DDR)

A design is only as good as its justification. For each decision below, the report must contain one entry of at **1/4 a page** with the structure **Choice – Alternatives considered – Justification – Evidence that it works**.

| ID | Decision | Question your entry must answer |
|---|---|---|
| D1 | A log (Kafka) between producers and consumers | What would break if the simulator wrote directly to the engine, or directly to InfluxDB? |
| D2 | Message keys and partition counts | Why `athlete_id` as key? Which guarantee does it give and which does it not? What would 1 and what would 32 partitions change? |
| D3 | Event-time windows with allowed lateness and a late side output | Why not processing time? What is the price of a larger allowed lateness? Why a side output and not discarding? |
| D4 | One watermark from per-partition progress (minimum over active partitions, with idleness); the buoy as an extra clock | Why the minimum and not the maximum? What goes wrong while the engine catches up after a restart if one partition has raced ahead? What happens to the last windows of a heat if only telemetry advances the clock, and to a partition that goes silent? |
| D5 | Leaderboard as an order-insensitive merge on `(ride_id, rev)` | Why can the arrival order not be trusted? Which three algebraic properties does the merge need? |
| D6 | At-least-once delivery with idempotent state instead of transactional exactly-once | Where exactly is the duplicate created after a crash, and which mechanism neutralises it at each stage? |
| D7 | Compacted topics for derived state | What is the guarantee of compaction and what is it not? Why may the active segment hide old values? |
| D8 | Three network zones | Which service belongs to which zone and why? What does the isolation probe prove, and what does it not prove? |
| D9 | InfluxDB point identity, timestamps and the choice of tags | Which messages overwrite themselves, which must not, and how did you choose between tag and field? |
| D10 | One Telegraf consumer group per topic; `max_undelivered_messages` | What happens to acknowledgements while InfluxDB is down? What would two inputs sharing one group do? |
| D11 | Alarm design, in particular the silent athlete | Why can a write-triggered threshold rule never fire when data stops? How does the empty window solve it, and what is its cost? |
| D12 | Integer arithmetic for window statistics | Why does the order of arrival change a floating-point mean, and why does it matter here? |
| D13 | Containers, pinned images, secrets, and the platform as code (set-up jobs, provisioned dashboard) | Which risks does each choice address? Which parts of the platform would be lost or irreproducible if the database, the alarms or the dashboard were created by hand? What would a non-reproducible start-up cost during the defence? |

## 6. Tasks

Work in this order. Each part ends with a checkpoint that you can run yourself.

### Part A – Platform (all three platforms)

1. Create the token: `scripts/make_token.py` (the same helper as PL07 and PL09; see the header of `compose.yaml`). It is the only step that precedes the start of the stack.
2. Complete `compose.yaml` (TODO 1–4). Replace the single network by three zones and attach every service only to the zones it needs. Add the scoring engine, `telegraf-ingest` and `telegraf-edge`. `telegraf-ingest` must wait for `influxdb3-init` to complete.
3. Write `telegraf/ingest.conf` (six more inputs) and `telegraf/edge.conf`.
4. Start the stack and run the isolation probe:
   ```
   docker compose up -d --build
   docker compose --profile tools run --rm probe
   ```
   *Checkpoint A:* `docker compose ps -a` shows the three one-shot jobs (`kafka-init`, `influxdb3-init`, `alarms-init`) as exited with code 0 (`alarms-init` is only complete after TODO 5 and needs internet access), and every line of the probe report says `as_designed: true`. Keep the report in `evidence/A_probe.json`.

### Part B – Scoring engine

Implement `core.py` and `engine.py`. You do not need Docker for this part. With a local Python, run the first two commands from the `scoring_engine` folder; the third runs from the folder that contains `compose.yaml`.

```
# macOS / Linux
python3 -m unittest discover -s tests -v
# Windows PowerShell
py -m unittest discover -s tests -v
# no local Python (PowerShell form; use "$PWD:/work" on macOS and Linux)
docker run --rm -v "${PWD}:/work" -w /work/scoring_engine python:3.11-slim python -m unittest discover -s tests -v
```

The tests use an in-memory stand-in for Kafka (`tests/harness.py`) that partitions by the same hash as Kafka, interleaves partitions, and can crash your engine at an arbitrary moment. *Checkpoint B:* all public tests pass. They do not cover everything: the defence runs the same checks on other seeds and other crash points.

### Part C – End-to-end run

```
docker compose --profile run run --rm simulator --heat-minutes 10 --speedup 4
docker compose --profile tools run --rm verify --seed 2026
```

`--speedup 4` publishes four times faster than real time; the event times still describe the full 10-minute heat. *Checkpoint C:* checks K1–K4 and I1–I3 of `verify` pass. Hard checks fail the exit code, soft checks (A1–A3) only warn.

### Part D – Alarms and dashboard

Both products of this part are delivered as code (section 3.2).

1. **Alarms (TODO 5).** Complete `scripts/setup/setup.sh`: create the three triggers of section 4.5 after the notifier that the starter already creates. Use the PL07 handout for the syntax of `influxdb3 create trigger`. Run the job again with `docker compose run --rm alarms-init`, provoke each alarm with the public seed, and collect the webhook output (`docker compose logs webhook`).
2. **Dashboard (TODO 6).** Build the four panels of section 4.6, export them to `dashboard/nazare.json` and write `dashboard/queries.sql`.
3. **Clean-start proof.** Run `docker compose down -v`, create the token again, run `docker compose up -d --build`, then the simulator and `verify`. The alarms must fire, and the dashboard must show your four panels with data, without any other action. Keep the screenshots and the output of `docker compose ps -a` in `evidence/`.

*Checkpoint D:* the clean-start proof succeeds. Checks A1–A3 (alarms) and G1 (dashboard found, at least four panels with a query) of `verify` are soft checks; read their output, it is evidence for your report.

### Part E – Resilience experiments

Each experiment follows the same protocol: **hypothesis → steady state → disturbance → observation → conclusion**. Write the hypothesis *before* you run it. Store the commands, the relevant log lines and the output of `verify` in `evidence/`.

| ID | Disturbance | What you must show |
|---|---|---|
| E1 | `docker compose kill scoring-engine` at roughly half of a heat, then restart it (`docker compose start scoring-engine`, unless your restart policy already did) | `verify` passes after the heat. Explain from the log which input was replayed and why no reading was counted twice. |
| E2 | `docker compose stop influxdb3-core` for about 60 s during a heat, then `start` | No loss in InfluxDB (I1–I3). State what Telegraf did with the metrics and with the Kafka acknowledgements meanwhile. |
| E3 | Stop the engine, reset its consumer group to the beginning of `nazare.athlete.telemetry`, start it again | The result after the full replay equals the result before. |
| E4 | Choose a fourth experiment of your own (for example: stop Kafka, change the allowed lateness, publish the heat twice) | A hypothesis you could have been wrong about, and the evidence. |

For E3, the offset reset must be done while the group is inactive:

```
docker compose stop scoring-engine
docker compose exec kafka kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group scoring-engine --topic nazare.athlete.telemetry --reset-offsets --to-earliest --execute
docker compose start scoring-engine
```

### Part F – Report

At most 8 pages in PDF: architecture diagram of your final deployment, the DDR (D1–D13), the evidence index, and a short critical section on the limits of your solution (what does the platform *not* guarantee?).

## 7. Deliverables

A single archive `SIC_Nazare_<student numbers>.zip` with this layout:

```
compose.yaml            telegraf/ingest.conf  telegraf/edge.conf
scoring_engine/         (core.py engine.py main.py Dockerfile requirements.txt tests/)
scripts/                (everything you changed or added, including scripts/setup/setup.sh)
grafana/provisioning/   (as provided, unless you changed it)
dashboard/nazare.json   dashboard/queries.sql
evidence/               (A_probe.json, E1…E4, clean-start proof, screenshots, verify outputs)
report.pdf
README.md               (how to start from a clean clone, on each of the three platforms)
```

Do **not** include `token.env`, `secrets/admin-token.json`, virtual environments or `__pycache__`. A submission that contains a credential loses the marks of decision D13. A submission that needs a manual step after `docker compose up -d --build` (other than the token) is not self-contained and loses marks in parts A and D.

## 8. Defence (15 minutes per pair)

The slot is short. Have the images built or pulled on your machine before it starts.

1. Start the stack from a clean clone (`docker compose down -v` first) on the machine of your choice: the token, then `docker compose up -d --build`. The instructor opens Grafana and checks that the dashboard exists and that the alarm triggers are present; you may not do anything else by hand.
2. The instructor announces a seed. You run the heat with `--speedup 4` and then `verify`.
3. The instructor injects one disturbance of their choice (kill the engine, stop InfluxDB, reset offsets) while a heat is running.
4. Each student answers individual questions on any part of the code and the DDR. Both students must be able to explain every line of `main.py`.

## 9. Assessment

| Part | Criterion | Points |
|---|---|---|
| A | Compose, zones, secrets, probe, one-command start, same result on the three platforms | 3 |
| B | Engine: public tests, hidden seeds, crash and replay | 5 |
| C | Ingestion and storage: contract respected, K1–K4, I1–I3 | 3 |
| D | Alarms and dashboard as code, understanding of plugin behaviour | 3 |
| E | Experiments: hypothesis, evidence, conclusion | 3 |
| DDR | Quality of the justification and of the sources | 3 |
| Defence | Individual understanding | Multiplier factor [0,1] |
| | **Total** | **20** |

## 10. Hints and common pitfalls

* **Windows align to the epoch, not to the heat start.** The simulator starts the heat on a 30 s boundary for this reason. Check your window arithmetic with a negative remainder in mind.
* **`late` is a verdict about the watermark at the time of arrival**, not about how old the reading is.
* **The silent athlete shares a Kafka partition with another athlete.** The simulator guarantees it. Explain in D4 what would happen to the watermark if the only athlete of a partition fell silent for 45 s.
* **A closed window is not forgotten.** What would you do when a reading of an already closed window arrives again after a restart? The bitmask exists for this question.
* **Do not commit the offset you have *read*; commit the offset you no longer *need*.**
* **InfluxDB overwrites a point with the same measurement, tag set and timestamp.** Look at `ride_score` for one athlete after the run. Is the stored revision always the latest one? Why?
* `docker compose down -v` deletes every volume, including the token the server has already adopted. Create a new token after it, or keep the old files.
* The Processing Engine downloads plugins from GitHub at trigger creation. If the network blocks it, say so in the report and use the offline fallback of the PL07 notes. Only `alarms-init` needs the internet; the rest of the platform starts without it.
* **The set-up jobs run on every `docker compose up`.** A job that fails the second time ("already exists") breaks the one-command start. Test it by starting twice.
* **The file is the source of truth for the dashboard.** Changes made in the Grafana interface are not saved to `dashboard/nazare.json` by themselves. Export again, and look at `git diff` before you deliver.
* Grafana receives the InfluxDB token through its environment (`token.env`) and not through a file in the repository. Explain in D13 why this is acceptable here and what you would do in production.
* On Windows, keep the repository on the Linux-style line endings of `.gitattributes`; a shell script with CRLF endings fails inside a container with a misleading error.

