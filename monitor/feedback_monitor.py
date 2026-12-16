#!/usr/bin/env python3
"""Read-only watcher for the feedback CronJob that alerts through GC Notify."""

import argparse
import copy
import datetime as dt
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import ssl
import threading
import time
import urllib.error
import urllib.request


API = "https://kubernetes.default.svc"
NAMESPACE = os.getenv("POD_NAMESPACE", "pagesuccess")
CRONJOB = os.getenv("CRONJOB_NAME", "feedback-cj")
STATE_CONFIGMAP = os.getenv("STATE_CONFIGMAP", "feedback-cj-monitor-state")
STATE_DATA_KEY = "state.json"
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))
NO_SUCCESS_THRESHOLD_SECONDS = int(os.getenv("NO_SUCCESS_THRESHOLD_SECONDS", "2100"))
NOTIFY_RETRY_BASE_SECONDS = int(os.getenv("NOTIFY_RETRY_BASE_SECONDS", "60"))
NOTIFY_RETRY_MAX_SECONDS = int(os.getenv("NOTIFY_RETRY_MAX_SECONDS", "1800"))
NOTIFY_PERMANENT_RETRY_SECONDS = int(os.getenv("NOTIFY_PERMANENT_RETRY_SECONDS", "21600"))
SEND_RECOVERY_EMAIL = os.getenv("SEND_RECOVERY_EMAIL", "true").lower() == "true"
LISTEN_PORT = int(os.getenv("LISTEN_PORT", "8080"))
HEALTH_MAX_AGE_SECONDS = int(os.getenv("HEALTH_MAX_AGE_SECONDS", str(max(POLL_SECONDS * 4, 120))))
TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token"
CA_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

HEALTH_LOCK = threading.Lock()
STARTED_AT = time.monotonic()
LAST_POLL_OK_AT = None

MAX_ERROR_BODY_LEN = 500
CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
WAITING_FAILURE_REASONS = {
    "ImagePullBackOff",
    "ErrImagePull",
    "CreateContainerConfigError",
    "CreateContainerError",
    "InvalidImageName",
    "CrashLoopBackOff",
}


class NotificationSendError(Exception):
    def __init__(self, message, retryable):
        super().__init__(message)
        self.retryable = retryable


def utc_now():
    return dt.datetime.now(dt.timezone.utc)


def parse_time(value):
    if not value:
        return None
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def record_poll_success(now_monotonic=None):
    global LAST_POLL_OK_AT
    with HEALTH_LOCK:
        LAST_POLL_OK_AT = time.monotonic() if now_monotonic is None else now_monotonic


def is_healthy(now_monotonic=None):
    now = time.monotonic() if now_monotonic is None else now_monotonic
    with HEALTH_LOCK:
        reference = LAST_POLL_OK_AT if LAST_POLL_OK_AT is not None else STARTED_AT
    return (now - reference) <= HEALTH_MAX_AGE_SECONDS


def sanitize_log_text(text, max_len=MAX_ERROR_BODY_LEN):
    cleaned = CONTROL_CHAR_RE.sub(" ", text).strip()
    if len(cleaned) > max_len:
        return cleaned[:max_len] + "..."
    return cleaned


def request(path, method="GET", body=None):
    with open(TOKEN_PATH, encoding="utf-8") as token_file:
        token = token_file.read().strip()
    data = None if body is None else json.dumps(body).encode()
    content_type = "application/merge-patch+json" if method == "PATCH" else "application/json"
    req = urllib.request.Request(
        API + path,
        data=data,
        method=method,
        headers={"Authorization": "Bearer " + token, "Content-Type": content_type},
    )
    context = ssl.create_default_context(cafile=CA_PATH)
    with urllib.request.urlopen(req, context=context, timeout=15) as response:
        return json.loads(response.read())


def send_email(failure_type, run_id, when, logs_location="Kubernetes Job/Pod logs"):
    required = ("NOTIFY_API_KEY", "NOTIFY_FAILURE_EMAIL", "NOTIFY_FAILURE_TEMPLATE_ID")
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise NotificationSendError(
            "GC Notify configuration is missing: " + ", ".join(missing), retryable=False
        )
    payload = {
        "email_address": os.environ["NOTIFY_FAILURE_EMAIL"],
        "template_id": os.environ["NOTIFY_FAILURE_TEMPLATE_ID"],
        "reference": run_id[:100],
        "personalisation": {
            "job_name": CRONJOB,
            "failure_time": when.isoformat(),
            "failure_type": failure_type,
            "run_id": run_id,
            "logs_location": logs_location,
        },
    }
    req = urllib.request.Request(
        "https://api.notification.canada.ca/v2/notifications/email",
        data=json.dumps(payload).encode(),
        method="POST",
        headers={
            "Authorization": os.environ["NOTIFY_API_KEY"],
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            response.read()
    except urllib.error.HTTPError as exc:
        body = ""
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            body = ""
        detail = sanitize_log_text(body)
        print(
            f"GC Notify request failed: status={exc.code} reason={exc.reason} body={detail}",
            flush=True,
        )
        raise NotificationSendError(
            f"GC Notify returned HTTP {exc.code}",
            retryable=exc.code in {408, 425, 429, 500, 502, 503, 504},
        ) from exc
    except ssl.SSLCertVerificationError as exc:
        raise NotificationSendError(f"GC Notify TLS certificate validation failed: {exc}", False) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise NotificationSendError(f"GC Notify transport failure: {exc}", retryable=True) from exc


def load_state():
    path = f"/api/v1/namespaces/{NAMESPACE}/configmaps/{STATE_CONFIGMAP}"
    try:
        cm = request(path)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            raise RuntimeError(f"required state ConfigMap {STATE_CONFIGMAP} is missing") from exc
        raise
    raw = cm.get("data", {}).get(STATE_DATA_KEY, "{}")
    data = json.loads(raw)
    return data if isinstance(data, dict) else {}


def save_state(state):
    encoded = json.dumps(state)
    path = f"/api/v1/namespaces/{NAMESPACE}/configmaps/{STATE_CONFIGMAP}"
    request(path, "PATCH", {"data": {STATE_DATA_KEY: encoded}})


def job_condition(job, condition_type):
    conditions = job.get("status", {}).get("conditions", [])
    return next(
        (c for c in conditions if c.get("type") == condition_type and c.get("status") == "True"),
        None,
    )


def last_successful_time(cronjob, jobs):
    times = []
    cj_success = parse_time(cronjob.get("status", {}).get("lastSuccessfulTime"))
    if cj_success:
        times.append(cj_success)
    for job in jobs:
        complete = job_condition(job, "Complete")
        if not complete:
            continue
        completed = parse_time(job.get("status", {}).get("completionTime")) or parse_time(
            complete.get("lastTransitionTime")
        )
        if completed:
            times.append(completed)
    return max(times) if times else None


def extract_pod_failure_reason(pods):
    for pod in pods:
        status = pod.get("status", {})
        statuses = list(status.get("initContainerStatuses", [])) + list(
            status.get("containerStatuses", [])
        )
        for container_status in statuses:
            waiting_reason = container_status.get("state", {}).get("waiting", {}).get("reason")
            if waiting_reason in WAITING_FAILURE_REASONS:
                return waiting_reason
            for state_key in ("state", "lastState"):
                terminated = container_status.get(state_key, {}).get("terminated", {})
                term_reason = terminated.get("reason")
                if not term_reason or term_reason == "Completed":
                    continue
                if term_reason != "Error":
                    return term_reason
                exit_code = terminated.get("exitCode")
                if isinstance(exit_code, int) and exit_code != 0:
                    return f"Error (exit {exit_code})"
                return term_reason
    return None


def get_job_pod_failure_reason(job_name):
    if not job_name:
        return None
    path = f"/api/v1/namespaces/{NAMESPACE}/pods?labelSelector=batch.kubernetes.io/job-name={job_name}"
    try:
        result = request(path)
    except Exception:
        return None
    reason = extract_pod_failure_reason(result.get("items", []))
    return sanitize_log_text(reason, max_len=64) if reason else None


def format_job_failure_type(job_name, reason, pod_reason_fn=get_job_pod_failure_reason):
    pod_reason = pod_reason_fn(job_name)
    if pod_reason:
        if reason and reason != pod_reason:
            return f"Kubernetes Pod failure: {pod_reason} ({reason})"
        return f"Kubernetes Pod failure: {pod_reason}"
    return f"Kubernetes Job failure: {reason or 'Job failed'}"


def logs_hint(job_name):
    if job_name:
        return f"kubectl logs job/{job_name} -n {NAMESPACE}"
    return f"kubectl describe cronjob/{CRONJOB} -n {NAMESPACE}"


def stale_failure_type(threshold_seconds=None):
    seconds = NO_SUCCESS_THRESHOLD_SECONDS if threshold_seconds is None else threshold_seconds
    if seconds % 60 == 0:
        return f"No successful execution in {seconds // 60} minutes"
    return f"No successful execution in {seconds} seconds"


def detect_failure_signal(cronjob, jobs, now):
    """Return an incident signal without querying Pods, or None when healthy."""
    if cronjob is None:
        return {"kind": "missing", "type": "CronJob missing", "started_at": now, "job_name": None}

    if cronjob.get("spec", {}).get("suspend") is True:
        return {
            "kind": "suspended",
            "type": "CronJob suspended",
            "started_at": now,
            "job_name": None,
        }

    last_success = last_successful_time(cronjob, jobs)
    failed_jobs = []
    for job in jobs:
        failed = job_condition(job, "Failed")
        if not failed:
            continue
        metadata = job.get("metadata", {})
        failed_at = parse_time(failed.get("lastTransitionTime")) or parse_time(
            metadata.get("creationTimestamp")
        )
        if failed_at is None:
            continue
        if last_success is not None and failed_at <= last_success:
            continue
        failed_jobs.append(
            {
                "kind": "job_failure",
                "type": failed.get("reason") or "Job failed",
                "started_at": failed_at,
                "job_name": metadata.get("name"),
            }
        )
    if failed_jobs:
        return min(failed_jobs, key=lambda item: item["started_at"])

    baseline = last_success or parse_time(cronjob.get("metadata", {}).get("creationTimestamp"))
    if baseline is not None:
        stale_since = baseline + dt.timedelta(seconds=NO_SUCCESS_THRESHOLD_SECONDS)
        if now >= stale_since:
            return {
                "kind": "stale",
                "type": stale_failure_type(),
                "started_at": stale_since,
                "job_name": None,
            }
    return None


def build_run_id(kind, when, job_name=None):
    return f"{CRONJOB}-{kind}-{int(when.timestamp())}" if job_name is None else f"{job_name}-{kind}"


def queue_notification(state, kind, failure_type, when, job_name=None, queued_at=None):
    run_id = build_run_id(kind, when, job_name)
    state["pending_notification"] = {
        "kind": kind,
        "failure_type": failure_type,
        "run_id": run_id,
        "when": when.isoformat(),
        "logs_location": logs_hint(job_name),
        "attempts": 0,
        "next_attempt_at": (queued_at or utc_now()).isoformat(),
        "permanent_failure": None,
    }


def evaluate_outage(cronjob, jobs, state, now, pod_reason_fn=get_job_pod_failure_reason):
    """Update the persisted outage state without sending external notifications."""
    state = copy.deepcopy(state)
    incident = state.get("incident")
    last_success = last_successful_time(cronjob, jobs) if cronjob is not None else None

    if incident is not None and last_success is not None:
        if last_success > parse_time(incident["started_at"]):
            pending = state.get("pending_notification")
            if incident.get("failure_delivered"):
                if SEND_RECOVERY_EMAIL and not (
                    pending is not None and pending.get("kind") == "recovery"
                ):
                    queue_notification(
                        state,
                        "recovery",
                        "CronJob recovered",
                        last_success,
                        None,
                        now,
                    )
                    incident["recovered_at"] = last_success.isoformat()
                    state["incident"] = incident
                elif not SEND_RECOVERY_EMAIL:
                    state.pop("incident", None)
                    state.pop("pending_notification", None)
            elif pending is None:
                state.pop("incident", None)
                state.pop("pending_notification", None)
            else:
                # Avoid sending a stale failure after recovery. If its delivery was delayed,
                # replace it with one recovery message that includes the original failure.
                if SEND_RECOVERY_EMAIL:
                    queue_notification(
                        state,
                        "recovery",
                        f"CronJob recovered after delayed failure alert: {incident['failure_type']}",
                        last_success,
                        None,
                        now,
                    )
                    incident["recovered_at"] = last_success.isoformat()
                    state["incident"] = incident
                else:
                    state.pop("incident", None)
                    state.pop("pending_notification", None)
            return state

    signal = detect_failure_signal(cronjob, jobs, now)
    if signal is None:
        return state

    is_stale_incident = incident is not None and (
        incident.get("kind") == "stale"
        or incident.get("failure_type", "").startswith("No successful execution in ")
    )
    if incident is None:
        failure_type = (
            format_job_failure_type(signal["job_name"], signal["type"], pod_reason_fn)
            if signal["kind"] == "job_failure"
            else signal["type"]
        )
        incident = {
            "kind": signal["kind"],
            "started_at": signal["started_at"].isoformat(),
            "failure_type": failure_type,
            "job_name": signal.get("job_name"),
            "failure_delivered": False,
        }
        state["incident"] = incident
        queue_notification(
            state,
            "failure",
            failure_type,
            signal["started_at"],
            signal.get("job_name"),
            now,
        )
    elif is_stale_incident and signal["kind"] == "job_failure":
        # If a more specific terminal Job/Pod failure appears during the same outage, use it
        # without resetting retry backoff on an already queued notification.
        failure_type = format_job_failure_type(signal["job_name"], signal["type"], pod_reason_fn)
        incident["kind"] = "job_failure"
        incident["failure_type"] = failure_type
        incident["job_name"] = signal.get("job_name")
        state["incident"] = incident
        pending = state.get("pending_notification")
        if pending is not None and pending.get("kind") == "failure":
            pending["failure_type"] = failure_type
            pending["run_id"] = build_run_id(
                "failure", signal["started_at"], signal.get("job_name")
            )
            pending["when"] = signal["started_at"].isoformat()
            pending["logs_location"] = logs_hint(signal.get("job_name"))
    return state


def retry_delay(attempts):
    exponent = max(0, attempts - 1)
    return min(NOTIFY_RETRY_BASE_SECONDS * (2**exponent), NOTIFY_RETRY_MAX_SECONDS)


def deliver_pending_notification(state, now, notify_fn=send_email, save_fn=save_state):
    """Attempt one due notification and return updated state with retry metadata."""
    state = copy.deepcopy(state)
    pending = state.get("pending_notification")
    if pending is None:
        return state
    next_attempt = parse_time(pending.get("next_attempt_at"))
    if next_attempt is not None and now < next_attempt:
        return state

    pending = dict(pending)
    attempts = int(pending.get("attempts", 0)) + 1
    pending["attempts"] = attempts
    pending["next_attempt_at"] = (
        now + dt.timedelta(seconds=retry_delay(attempts))
    ).isoformat()
    state["pending_notification"] = pending
    save_fn(state)

    try:
        notify_fn(
            pending["failure_type"],
            pending["run_id"],
            parse_time(pending["when"]),
            pending["logs_location"],
        )
    except NotificationSendError as exc:
        if exc.retryable:
            pending["permanent_failure"] = None
            print(
                f"GC Notify temporary failure; retry {attempts} scheduled at "
                f"{pending['next_attempt_at']}: {exc}",
                flush=True,
            )
        else:
            pending["permanent_failure"] = str(exc)
            pending["next_attempt_at"] = (
                now + dt.timedelta(seconds=NOTIFY_PERMANENT_RETRY_SECONDS)
            ).isoformat()
            state["pending_notification"] = pending
            print(
                f"GC Notify permanent failure; retry scheduled at "
                f"{pending['next_attempt_at']} after configuration can be corrected: {exc}",
                flush=True,
            )
        return state
    except Exception as exc:
        # Unknown transport errors are treated as temporary; state prevents a tight retry loop.
        print(
            f"GC Notify unexpected failure; retry {attempts} scheduled at "
            f"{pending['next_attempt_at']}: {exc}",
            flush=True,
        )
        return state

    if pending["kind"] == "failure":
        incident = dict(state.get("incident", {}))
        incident["failure_delivered"] = True
        state["incident"] = incident
        state.pop("pending_notification", None)
        if incident.get("recovered_at") and SEND_RECOVERY_EMAIL:
            queue_notification(
                state,
                "recovery",
                "CronJob recovered",
                parse_time(incident["recovered_at"]),
                None,
                now,
            )
        elif incident.get("recovered_at"):
            state.pop("incident", None)
    elif pending["kind"] == "recovery":
        state.pop("pending_notification", None)
        state.pop("incident", None)
    print(f"Sent GC Notify {pending['kind']} email ({pending['run_id']})", flush=True)
    return state


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/healthz":
            self.send_error(404)
            return
        if is_healthy():
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(503)
            self.end_headers()
            self.wfile.write(b"unhealthy")

    def log_message(self, fmt, *args):
        return


def run_health_server():
    try:
        server = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), HealthHandler)
        server.serve_forever()
    except Exception as exc:
        print(f"Health server crashed: {type(exc).__name__}: {exc}", flush=True)
        os._exit(1)


def watch_once():
    base = f"/apis/batch/v1/namespaces/{NAMESPACE}"
    try:
        cronjob = request(f"{base}/cronjobs/{CRONJOB}")
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
        cronjob = None
    jobs = []
    if cronjob is not None:
        selector = f"batch.kubernetes.io/cronjob-name={CRONJOB}"
        result = request(f"{base}/jobs?labelSelector={selector}")
        jobs = result.get("items", [])
    state = load_state()
    new_state = evaluate_outage(cronjob, jobs, state, utc_now())
    if new_state != state:
        save_state(new_state)
    state = deliver_pending_notification(new_state, utc_now())
    if state != new_state:
        save_state(state)
    record_poll_success()


def send_test_email():
    when = utc_now()
    run_id = f"{CRONJOB}-test-{int(when.timestamp())}"
    send_email(
        "GC Notify test (no cron processing)",
        run_id,
        when,
        "Manual monitor test",
    )
    print(f"Sent GC Notify test email ({run_id})", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Monitor the feedback CronJob via GC Notify.")
    parser.add_argument(
        "--send-test",
        action="store_true",
        help="Send a single GC Notify test email and exit.",
    )
    args = parser.parse_args()
    if args.send_test:
        send_test_email()
        return

    threading.Thread(target=run_health_server, daemon=True).start()
    print(
        f"Read-only monitor started for {NAMESPACE}/{CRONJOB}; healthz on port {LISTEN_PORT}",
        flush=True,
    )
    while True:
        try:
            watch_once()
        except Exception as exc:  # Keep the monitor alive through transient API or Notify errors.
            print(f"Monitor check failed: {type(exc).__name__}: {exc}", flush=True)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
