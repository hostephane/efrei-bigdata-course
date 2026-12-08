# Kafka & Spark in production - EFREI Bac+5

Hands-on course material: from Kafka/Spark processing to a real-life, end-to-end data project.
You will run a complete local pipeline: **simulator -> Kafka -> Spark Structured Streaming -> Delta Lake -> Postgres / alerts**.

## Course at a glance
| # | Date | Theme | You will be able to |
|---|---|---|---|
| 1 | Tue 1 Dec PM | From processing to use cases | Run the pipeline end to end and use its results in 3 ways |
| 2 | Tue 8 Dec AM | Streaming mechanics | Explain Kafka ordering and offsets, event time, watermarks and output modes |
| 3 | Tue 8 Dec PM | Storage and caches | Choose file formats, partitioning and caches |
| 4 | Wed 9 Dec AM | Lakehouse (Delta) | Build reliable Bronze / Silver / Gold tables |
| 5 | Wed 9 Dec PM | Serving the results | Dashboard, API with a cache, alert consumer |
| 6 | Wed 13 Jan AM | Reliability and operations | Exactly-once, monitoring, recovery, project clinic |
| 7 | Tue 19 Jan AM | Project demos | Present and defend your architecture |
| 8 | Tue 19 Jan PM | Individual exam | In person |

Evaluation: a team project (architecture, pipeline, consumers, reliability, demo) and an individual in-person exam. The weights will be confirmed in class.

After each session, a short summary is added to [notes/](notes/): [session 1](notes/session1.md), [session 2](notes/session2.md).

**Get notified:** on this page, click **Watch**, then **Custom**, tick **Releases**. You get one email each time a session is published (`session-1`, `session-2`, ...). Then update your files as described in section 4.

## Diagnostic quiz (session 1)
A short, **ungraded** quiz (10 questions on Kafka and Spark) at the start of session 1. It tells us what to revisit before the lab.

**Link:** https://efrei-bigdataframework2.ammateck.workers.dev

- It opens when the teacher starts it in class: before that, the page shows "not open yet".
- Use your **team name**, not your own name.
- If a class code is required, it is shown in class.
- You see your score and an explanation for each question straight after submitting. You can resubmit.
- Works on a phone or a laptop, no account needed.

## 1. Prerequisites

### Knowledge
| Topic | Minimum level |
|---|---|
| Python | Variables, functions, imports, reading a stack trace |
| SQL | SELECT, WHERE, GROUP BY, JOIN |
| Kafka | Topic, partition, key, consumer group, offset |
| Spark | DataFrame API, `readStream` / `writeStream` basics |
| Command line | Navigate folders, run commands |

Gaps are fine: session 1 starts with a short diagnostic quiz and a recap.

### Laptop
| | Minimum | Recommended |
|---|---|---|
| RAM | 8 GB (close other apps, give Docker 6 GB) | 16 GB |
| Free disk | 10 GB | 20 GB |
| CPU | 64-bit, virtualization enabled in BIOS/UEFI | 4+ cores |
| OS | Windows 10/11 64-bit, macOS, or Linux | Windows 11 with WSL 2 |

No cloud account is needed. Everything runs locally.
Not sure your laptop qualifies? Tell the teacher **before** the first class.

## 2. Setup (once, before session 1, about 30-45 minutes)
The first start downloads about 4-5 GB: do it on a good connection, not in class.

1. **Install Docker Desktop**: https://www.docker.com/products/docker-desktop/
   Windows: accept WSL 2 when asked, and restart if prompted. Free for education and personal use (check your licence on a company laptop).
2. **Give Docker 6 GB of memory**
   - Windows (WSL 2): create `%UserProfile%\.wslconfig` containing
     ```
     [wsl2]
     memory=6GB
     ```
     then run `wsl --shutdown` and start Docker Desktop again.
   - macOS: Docker Desktop, Settings, Resources, Memory 6 GB.
3. **Get this repository**
   ```
   git clone https://github.com/mngenius/efrei-bigdata-course.git
   cd efrei-bigdata-course/lab
   ```
   (or download the ZIP from GitHub and open a terminal in the `lab` folder)
4. **Check your machine**
   - Windows: `powershell -ExecutionPolicy Bypass -File tools\check_prereqs.ps1`
   - macOS / Linux: `bash tools/check_prereqs.sh`

   Fix every `[FAIL]` line before continuing. A terminal opened before installing Docker may not find it: open a new one.
5. **Download and start the stack**
   ```
   docker compose up -d --build
   docker compose ps
   ```
   `kafka`, `postgres` and `spark` should be `healthy`; `kafka-init` shows `exited (0)`, which is normal.
6. **Open Jupyter**: http://localhost:8888/lab?token=efrei
   (if you see a login page, type `efrei` in the "Password or token" field)
7. **Stop until class** to save battery: `docker compose stop`. Restart with `docker compose up -d`.

Ports used on your machine: 5432 (Postgres), 8888 (Jupyter), 4040 (Spark UI), 29092 (Kafka). Close any program using them.

## 3. During Lab 1
1. In the `lab` folder, start the data simulator:
   ```
   docker compose --profile sim up -d simulator
   ```
2. In Jupyter, open `work/lab1_student.ipynb`.
3. Run the cells **in order** with Shift+Enter. Cells marked **TODO** are yours to complete. Text cells just render.
4. Work in your team (3-4 people): one laptop runs the stack, everyone contributes.

| Step | What you build | You should see |
|---|---|---|
| 1-2 | Stack and simulator | Messages in the `clicks` topic |
| 3 | Parse JSON | Typed columns |
| 4 | Clean and deduplicate | No duplicate `event_id` |
| 5 | Silver table (Delta) | Files and a row count |
| 6 | 1-minute KPI to Postgres | Rows updating every minute |
| 7 | High-value orders to `alerts` | Messages in `alerts` |
| 8 | Spark SQL on Silver | Your first result table |

Then the team challenge, and the capstone brief at the end of the session.

### Useful commands
| Goal | Command |
|---|---|
| Spark UI | http://localhost:4040 |
| Look at the alerts topic | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alerts --from-beginning` |
| Query Postgres | `docker compose exec postgres psql -U lab -d shop -c "SELECT * FROM revenue_per_minute ORDER BY window_start DESC LIMIT 10"` |
| Restart the lab from scratch | In the notebook: `reset_lab(spark)`. To wipe everything: `docker compose down -v` |
| Stop everything | `docker compose --profile sim down` |

## 4. Updating the lab files
When the teacher announces an update (for example before session 2):

1. **Keep your work first.** In Jupyter, right-click `lab1_student.ipynb`, choose **Duplicate**, and rename the copy `my_lab1.ipynb`. (Or copy the file in your file explorer.) The update replaces `lab1_student.ipynb`.
2. **Get the new files**, with or without git:
   - **With git** (in the repository folder):
     ```
     git restore lab/notebooks/lab1_student.ipynb
     git pull
     ```
     `git restore` discards your changes to that one file, which is safe because you made a copy in step 1.
     If git still complains about other files you changed, run `git stash` first, then `git pull`.
   - **Without git**: download the ZIP again from GitHub and unzip it in a new folder. Copy your `my_lab1.ipynb` into the new `lab/notebooks/` folder if you want to keep it. Stop the old stack first (`docker compose down`, from the old `lab` folder).
3. **Rebuild the simulator** (from the `lab` folder):
   ```
   docker compose --profile sim up -d --build simulator
   docker compose up -d
   ```

## 5. Troubleshooting
| Problem | Fix |
|---|---|
| `git pull` says "local changes would be overwritten" | Follow section 4: copy your notebook, `git restore` it, then `git pull` |
| "Docker Desktop requires virtualization" | Enable Intel VT-x / AMD-V in BIOS/UEFI |
| `docker` not found | Open a new terminal (or restart the PC) after installing |
| WSL error on Windows | Run `wsl --update`, then restart Docker Desktop |
| Build is slow or hangs | Check your internet, rerun `docker compose up -d --build` |
| Containers exit with code 137 | Not enough memory: raise Docker memory (step 2) |
| Port already allocated | Another program uses it: close it |
| Jupyter shows a login page | The token is `efrei` |
| `'ellipsis' object has no attribute ...` | A TODO is still `...`: replace it with your code |
| `wait_for_...` prints "Nothing in ..." | The simulator is not running (see section 3, step 1) |
| Query fails after a restart | Use `reset_lab(spark)` and re-run from step 1 |

More detail: [lab/PREREQUISITES.md](lab/PREREQUISITES.md) and [lab/README.md](lab/README.md).

## Repository layout
```
notes/                 short summary of each session
lab/
  docker-compose.yml   Kafka (KRaft), Postgres, Spark + Jupyter, simulator
  notebooks/           lab1_student.ipynb and helper functions
  simulator/           clickstream generator (duplicates, late and malformed events on purpose)
  spark/               Spark + Delta + Kafka image
  postgres/            KPI table
  tools/               machine check scripts
```

The passwords and the Jupyter token in this repository are for your local lab only. Never reuse them anywhere else.
