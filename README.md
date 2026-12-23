## feedback-cj

**Page feedback cronjob:**
The purpose of this tool is to clean personal info of both the exit survey entries and page feedback entries, apply tags to page feedback entries, and sync the page feedback entries with the feedback-viewer and airtable.

## Running locally with Docker

You only need Docker and feedback-viewer checked out next to this repo; no Java, Maven, MongoDB or
secrets.

1. Clone the repository and run `docker-compose up` (or `docker compose up`) from its root.
2. The job runs once against the local MongoDB, logs what it cleaned and exits. MongoDB keeps
   running in the background.

Locally this shares one MongoDB with the feedback-viewer, like prod: both repos'
`docker-compose.yml` files use the project name `pagesuccess`. Whichever you start first creates
the database and the other reuses it, so comments the job processes show up in the local viewer
when you refresh its feedback page.

The first run builds the job image, which downloads the GLiNER model, then downloads Maven
dependencies. That can take a few minutes. Locally the job never calls
Airtable or Google Sheets, and it refuses to start if the database isn't local, so nothing you do
touches production.

### Making changes

Save your Java change, then run the job again:

```sh
docker-compose run --rm job
```

It recompiles from source on every run. A compile error shows up as `[ERROR]` lines and the job
doesn't start.

### Looking at the database

MongoDB is on `localhost:27017` (database `pagesuccess`). Connect with MongoDB Compass, or open a
shell with:

```sh
docker-compose exec mongodb mongosh pagesuccess
```

The job only picks up rows it hasn't processed yet. To give it something to clean, add sample
feedback, Top Task Survey answers and profanity words with:

```sh
docker-compose exec -T mongodb mongosh --quiet --file /dev/stdin < docker/seed/seed.js
```

Each row in `docker/seed/seed.js` has a comment saying what the job should do with it: scrub
personal info, delete it as junk or a duplicate, or leave it alone. Running it again adds another
copy of the rows.

### Sharing the database with the feedback-viewer

- **Ctrl+C stops the shared MongoDB**, also for the viewer. You don't need it here: `up` returns by
  itself when the job is done. If you did press it, `docker-compose start mongodb` brings it back.
- **`docker-compose down -v` wipes the shared database**, the viewer's data included.
- **"Found orphan containers ([pagesuccess-app-1])"** is expected: the viewer's app is part of the
  same project but not of this file. Don't pass `--remove-orphans`, which removes it.

### Everyday commands

| Command                              | What it does                                     |
| ------------------------------------ | ------------------------------------------------ |
| `docker-compose up`                  | Start MongoDB and run the job once               |
| `docker-compose run --rm job`        | Run the job again (e.g. after a code change)     |
| `docker-compose logs --since 5m job` | Show the last run's output                       |
| `docker-compose stop`                | Stop MongoDB (also for the viewer); data is kept |
| `docker-compose down -v`             | Wipe the shared local database                   |
| `make test`                          | Run the unit tests                               |
| `make fmt`                           | Format all files (CI fails PRs that need it)     |

### Troubleshooting

- **`docker: 'compose' is not a docker command`:** use `docker-compose` (with a hyphen) instead.
- **Port 27017 or 8001 is already in use:** stop whatever else is using it, such as a local
  MongoDB or a feedback-viewer stack started before the two shared a project name (stop that one
  with `docker-compose -p feedback-viewer down` in the viewer's folder; its data is kept).
- **`Local mode ... only runs against MongoDB on ...`:** `SPRING_DATA_MONGODB_URI` points somewhere
  other than your machine or the compose database. Local runs refuse that on purpose.
- **Debugging:** run `DEBUG_SUSPEND=y docker-compose run --rm --service-ports job`. The job waits
  until a Java debugger attaches to `localhost:8001`.

## Domain classes from feedback-viewer

The job uses feedback-viewer's domain classes (`Problem`, `TopTaskSurvey`, their repositories,
`BadWords`, `ContentService`) from the viewer's classes-only jar
(`PageSuccess-0.0.1-SNAPSHOT-classes.jar`).

- **CI** checks out feedback-viewer at `VIEWER_REF` (set in `.github/workflows/main.yml` and
  `pr-validate.yml`) and installs it before building.
- **Docker** builds it from `../feedback-viewer` on every run, so keep feedback-viewer checked out
  next to this repo. Set `VIEWER_DIR` to use another path.
- **Without Docker**, run this once, and again whenever the viewer's domain classes change:
  ```
  mvn -f ../feedback-viewer/pom.xml -DskipTests install
  ```

## Failure alerts with GC Notify

The in-cluster monitor in `kubernetes/feedback-cj-monitor.yml` watches `feedback-cj` externally without modifying the CronJob, its container image, or its execution behavior. It has read-only access to the CronJob, its Jobs, and its Pods, and stores its own outage state in the `feedback-cj-monitor-state` ConfigMap. The ConfigMap is created by the monitor manifest with no initial data; re-applying the manifest with standard `kubectl apply` preserves the monitor's state (avoid Server-Side Apply with `--force-conflicts` or `kubectl replace` on that ConfigMap).

The GC Notify email template must be configured with these personalisation fields: `job_name`, `failure_time`, `failure_type`, `run_id`, and `logs_location`. The monitor uses one template and sets `failure_type` to identify causes such as `Kubernetes Pod failure: OOMKilled`, `Kubernetes Job failure: BackoffLimitExceeded`, `No successful execution in 35 minutes`, `CronJob missing`, `CronJob suspended`, or `CronJob recovered`. It calls GC Notify Canada directly at `https://api.notification.canada.ca` and sends the full API key in the `Authorization` header. Use a real GC Notify API key in the documented `ApiKey-v1 ...` format and template UUID; do not commit credentials.

For Kubernetes, create a `feedback-cj-notify` Secret in the `pagesuccess` namespace with keys `api-key`, `recipient-email`, and `template-id`. A placeholder manifest is provided at `kubernetes/feedback-cj-notify-secret.example.yml`; copy it to the ignored `kubernetes/feedback-cj-notify-secret.yml`, replace every placeholder with real values, and apply it. Keep the real Secret file out of source control.

Build and push the monitor image from this repository root:

```sh
docker build -f monitor/Dockerfile -t tbsacr.azurecr.io/feedback-cj-monitor:1.0.0 .
docker push tbsacr.azurecr.io/feedback-cj-monitor:1.0.0
```

Apply the monitor after the `pagesuccess` namespace, `feedback-cj-acr-pull` image pull secret, and `feedback-cj-notify` Secret exist:

```sh
kubectl apply -f kubernetes/feedback-cj-monitor.yml
kubectl rollout status deployment/feedback-cj-monitor -n pagesuccess
kubectl logs deployment/feedback-cj-monitor -n pagesuccess
```

The monitor checks Kubernetes every 60 seconds and tracks one incident in its ConfigMap:

- It alerts immediately when a Job reaches terminal failure, the CronJob is missing (HTTP 404), or the CronJob is suspended.
- It alerts when `lastSuccessfulTime` is at least 35 minutes old. If the CronJob has never succeeded, its creation time starts that clock.
- A continuing incident sends one failure email and no reminders. The first successful execution ends the incident and sends one recovery email.
- Temporary GC Notify failures (transport errors, HTTP 408/425/429, or 5xx) are retried with exponential backoff from 60 seconds up to 30 minutes. Other failures are logged and retried every six hours, so fixing a Secret or template issue resumes delivery without editing monitor state.
- If the CronJob recovers before its failure email is delivered, that queued email is replaced with one recovery email that includes the original failure reason. This avoids sending a stale failure alert after recovery.
- State is saved before each send attempt so a monitor restart preserves the incident and retry schedule. If GC Notify accepts an email but its response is lost, a retry can still cause a duplicate; the stable reference helps identify that case.
- `GET /healthz` reports whether the monitor has recently completed its Kubernetes poll.

The monitor shares the cluster's availability: it cannot send while the cluster is unavailable.

To send a one-off GC Notify test email using the deployed monitor image and Secret without touching the CronJob:

```sh
kubectl exec -n pagesuccess deployment/feedback-cj-monitor -- python /app/feedback_monitor.py --send-test
```
