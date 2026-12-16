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

The first run downloads Maven dependencies and can take a few minutes. Locally the job never calls
Airtable or Google Sheets, and it refuses to start if the database isn't local. If GC Notify
environment variables are set, a failed run can still email the configured recipient.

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

When `Main.run()` fails with an exception during job execution, it sends an email through GC Notify and rethrows the exception so Kubernetes still records the Job as failed. Failures before `Main.run()` starts (for example, Spring context or bean initialization errors) do not trigger this alert. The email includes the job name, failure time and exception type, plus a run ID to correlate with the pod logs. It does not include exception messages, which can contain sensitive data.

The GC Notify email template must be configured with these personalisation fields: `job_name`, `failure_time`, `failure_type`, `run_id`, and `logs_location`. Set `NOTIFY_API_KEY`, `NOTIFY_FAILURE_EMAIL`, and `NOTIFY_FAILURE_TEMPLATE_ID` in the runtime environment. Use a real GC Notify service API key and template UUID; do not commit credentials.

For the Kubernetes CronJob, create a `feedback-cj-notify` Secret in the `pagesuccess` namespace with keys `api-key`, `recipient-email`, and `template-id`. A placeholder manifest is provided at `kubernetes/feedback-cj-notify-secret.example.yml`; copy it to the ignored `kubernetes/feedback-cj-notify-secret.yml`, replace every placeholder with the real values, then apply it with `kubectl apply -f kubernetes/feedback-cj-notify-secret.yml`. The CronJob reads these keys as environment variables. Keep the real Secret file out of source control. For a local run, export the same three environment variables in the shell before running the job.

This alert covers failures after the Java process starts. It cannot send an email for Kubernetes failures that prevent the container from starting, such as image-pull or scheduling failures.

To test GC Notify without running the cron workflow, build and publish an image containing the `NOTIFY_TEST_MODE` support, replace the image tag in `kubernetes/feedback-cj-notify-test-job.example.yml` with that immutable tag, and apply it only after confirming the Kubernetes context and namespace. The test mode sends one email with `failure_type` set to `GC Notify test (no cron processing)` and exits before Spring starts, so it does not connect to MongoDB or run cron services. It still sends a real email to `NOTIFY_FAILURE_EMAIL`. Check the Job status and logs with `kubectl get job feedback-cj-notify-test -n pagesuccess` and `kubectl logs job/feedback-cj-notify-test -n pagesuccess`. Delete the Job after the test if it has not expired: `kubectl delete job feedback-cj-notify-test -n pagesuccess`.
