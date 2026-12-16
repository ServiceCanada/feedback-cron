#!/usr/bin/env python3
"""Unit tests for incident detection, deduplication, retries, and recovery."""

import datetime as dt
import io
import json
import ssl
import threading
import unittest
from unittest import mock
import urllib.error
import urllib.request

import feedback_monitor as fm


def ts(hour, minute, second=0):
    return dt.datetime(2026, 12, 23, hour, minute, second, tzinfo=dt.timezone.utc)


def make_cronjob(last_success=None, created="2026-12-23T09:00:00Z", suspended=False):
    status = {}
    if last_success is not None:
        status["lastSuccessfulTime"] = last_success
    return {
        "metadata": {"creationTimestamp": created},
        "spec": {"suspend": suspended},
        "status": status,
    }


def make_job(name="feedback-cj-1000", failed_at="2026-12-23T10:02:00Z", reason="BackoffLimitExceeded"):
    return {
        "metadata": {
            "name": name,
            "creationTimestamp": "2026-12-23T10:00:00Z",
        },
        "status": {
            "conditions": [
                {
                    "type": "Failed",
                    "status": "True",
                    "lastTransitionTime": failed_at,
                    "reason": reason,
                }
            ]
        },
    }


class FailureDetectionTests(unittest.TestCase):
    def test_terminal_job_failure_queues_one_failure_alert(self):
        now = ts(10, 3)
        state = fm.evaluate_outage(
            make_cronjob("2026-12-23T09:51:00Z"),
            [make_job()],
            {},
            now,
            pod_reason_fn=lambda _: None,
        )

        incident = state["incident"]
        pending = state["pending_notification"]
        self.assertEqual(incident["failure_type"], "Kubernetes Job failure: BackoffLimitExceeded")
        self.assertEqual(incident["started_at"], ts(10, 2).isoformat())
        self.assertEqual(pending["kind"], "failure")
        self.assertEqual(pending["next_attempt_at"], now.isoformat())

    def test_no_success_threshold_is_exactly_35_minutes(self):
        cronjob = make_cronjob(last_success="2026-12-23T10:00:00Z")
        early = fm.evaluate_outage(cronjob, [], {}, ts(10, 34, 59))
        due = fm.evaluate_outage(cronjob, [], {}, ts(10, 35))

        self.assertEqual(early, {})
        self.assertEqual(
            due["incident"]["failure_type"], "No successful execution in 35 minutes"
        )
        self.assertEqual(due["pending_notification"]["when"], ts(10, 35).isoformat())

    def test_missing_and_suspended_cronjobs_create_incidents(self):
        missing = fm.evaluate_outage(None, [], {}, ts(10, 0))
        suspended = fm.evaluate_outage(make_cronjob(suspended=True), [], {}, ts(10, 0))

        self.assertEqual(missing["incident"]["failure_type"], "CronJob missing")
        self.assertEqual(suspended["incident"]["failure_type"], "CronJob suspended")
        self.assertEqual(missing["pending_notification"]["kind"], "failure")
        self.assertEqual(suspended["pending_notification"]["kind"], "failure")

    def test_same_incident_does_not_queue_duplicate_alerts(self):
        cronjob = make_cronjob(last_success="2026-12-23T10:00:00Z")
        state = fm.evaluate_outage(cronjob, [], {}, ts(10, 35))
        again = fm.evaluate_outage(cronjob, [], state, ts(10, 36))

        self.assertEqual(again, state)

    def test_old_failed_job_before_last_success_does_not_retrigger_incident(self):
        old_failed = make_job(
            name="feedback-cj-1000",
            failed_at="2026-12-23T10:02:00Z",
        )
        recovered_cronjob = make_cronjob(last_success="2026-12-23T10:11:00Z")

        next_state = fm.evaluate_outage(
            recovered_cronjob,
            [old_failed],
            {},
            ts(10, 12),
            pod_reason_fn=lambda _: "OOMKilled",
        )

        self.assertEqual(next_state, {})

    def test_evaluate_outage_does_not_mutate_caller_state_on_recovery(self):
        original_state = {
            "incident": {
                "started_at": ts(10, 0).isoformat(),
                "failure_type": "Kubernetes Job failure: BackoffLimitExceeded",
                "job_name": "feedback-cj-1000",
                "failure_delivered": False,
            },
            "pending_notification": {
                "kind": "failure",
                "failure_type": "Kubernetes Job failure: BackoffLimitExceeded",
                "run_id": "feedback-cj-1000-failure",
                "when": ts(10, 0).isoformat(),
                "logs_location": "kubectl logs job/feedback-cj-1000 -n pagesuccess",
                "attempts": 1,
                "next_attempt_at": ts(10, 10).isoformat(),
                "permanent_failure": None,
            },
        }
        recovered_cronjob = make_cronjob(last_success="2026-12-23T10:05:00Z")

        new_state = fm.evaluate_outage(recovered_cronjob, [], original_state, ts(10, 6))

        self.assertNotEqual(new_state, original_state)
        self.assertNotIn("recovered_at", original_state["incident"])
        self.assertEqual(new_state["incident"]["recovered_at"], ts(10, 5).isoformat())

    def test_stale_incident_upgrades_to_pod_failure_without_resetting_backoff(self):
        next_attempt = ts(10, 40).isoformat()
        state = {
            "incident": {
                "started_at": ts(10, 35).isoformat(),
                "failure_type": "No successful execution in 35 minutes",
                "job_name": None,
                "failure_delivered": False,
            },
            "pending_notification": {
                "kind": "failure",
                "failure_type": "No successful execution in 35 minutes",
                "run_id": f"{fm.CRONJOB}-failure-{int(ts(10, 35).timestamp())}",
                "when": ts(10, 35).isoformat(),
                "logs_location": f"kubectl describe cronjob/{fm.CRONJOB} -n {fm.NAMESPACE}",
                "attempts": 2,
                "next_attempt_at": next_attempt,
                "permanent_failure": None,
            },
        }
        cronjob = make_cronjob(last_success="2026-12-23T10:00:00Z")
        oom_job = make_job(
            name="feedback-cj-1030",
            failed_at="2026-12-23T10:36:00Z",
            reason="BackoffLimitExceeded",
        )

        upgraded = fm.evaluate_outage(
            cronjob,
            [oom_job],
            state,
            ts(10, 37),
            pod_reason_fn=lambda _: "OOMKilled",
        )

        self.assertEqual(
            upgraded["incident"]["failure_type"],
            "Kubernetes Pod failure: OOMKilled (BackoffLimitExceeded)",
        )
        self.assertEqual(upgraded["incident"]["job_name"], "feedback-cj-1030")
        pending = upgraded["pending_notification"]
        self.assertEqual(
            pending["failure_type"],
            "Kubernetes Pod failure: OOMKilled (BackoffLimitExceeded)",
        )
        self.assertEqual(pending["run_id"], "feedback-cj-1030-failure")
        self.assertEqual(pending["when"], ts(10, 36).isoformat())
        self.assertEqual(pending["logs_location"], f"kubectl logs job/feedback-cj-1030 -n {fm.NAMESPACE}")
        self.assertEqual(pending["attempts"], 2)
        self.assertEqual(pending["next_attempt_at"], next_attempt)
        self.assertNotEqual(upgraded, state)

    def test_no_success_label_uses_configured_threshold(self):
        cronjob = make_cronjob(last_success="2026-12-23T10:00:00Z")
        with mock.patch.object(fm, "NO_SUCCESS_THRESHOLD_SECONDS", 900):
            state = fm.evaluate_outage(cronjob, [], {}, ts(10, 15))
        self.assertEqual(
            state["incident"]["failure_type"], "No successful execution in 15 minutes"
        )
        self.assertEqual(state["incident"]["kind"], "stale")

    def test_three_hour_airtable_outage_sends_one_failure_one_recovery_and_caches_pod_lookup(self):
        notify = mock.Mock()
        pod_reason = mock.Mock(return_value="Error (exit 1)")
        save = mock.Mock()
        state = {}
        jobs = []
        last_success = "2026-12-23T09:51:00Z"

        for minute_offset in range(0, 180):
            now = ts(10, 2) + dt.timedelta(minutes=minute_offset)
            if minute_offset % 10 == 0:
                jobs.append(
                    make_job(
                        name=f"feedback-cj-{minute_offset}",
                        failed_at=now.isoformat().replace("+00:00", "Z"),
                    )
                )
            cronjob = make_cronjob(last_success=last_success)
            state = fm.evaluate_outage(cronjob, jobs, state, now, pod_reason_fn=pod_reason)
            state = fm.deliver_pending_notification(state, now, notify_fn=notify, save_fn=save)

        # Pod lookup only runs once when opening the incident, not on all 180 polls.
        self.assertEqual(pod_reason.call_count, 1)
        self.assertEqual(notify.call_count, 1)
        self.assertEqual(
            notify.call_args.args[0],
            "Kubernetes Pod failure: Error (exit 1) (BackoffLimitExceeded)",
        )

        # Airtable returns at 13:02; recovery email queued and delivered once.
        recovered = make_cronjob(last_success="2026-12-23T13:02:00Z")
        with mock.patch.object(fm, "SEND_RECOVERY_EMAIL", True):
            state = fm.evaluate_outage(recovered, jobs, state, ts(13, 3), pod_reason_fn=pod_reason)
            state = fm.deliver_pending_notification(state, ts(13, 3), notify_fn=notify, save_fn=save)

        self.assertEqual(state, {})
        self.assertEqual(notify.call_count, 2)
        self.assertEqual(notify.call_args.args[0], "CronJob recovered")


class DeliveryRetryTests(unittest.TestCase):
    def setUp(self):
        self.now = ts(10, 0)
        self.state = {
            "incident": {
                "started_at": self.now.isoformat(),
                "failure_type": "Kubernetes Job failure: BackoffLimitExceeded",
                "job_name": "feedback-cj-1000",
                "failure_delivered": False,
            },
            "pending_notification": {
                "kind": "failure",
                "failure_type": "Kubernetes Job failure: BackoffLimitExceeded",
                "run_id": "feedback-cj-1000-failure",
                "when": self.now.isoformat(),
                "logs_location": "kubectl logs job/feedback-cj-1000 -n pagesuccess",
                "attempts": 0,
                "next_attempt_at": self.now.isoformat(),
                "permanent_failure": None,
            },
        }

    def test_temporary_failure_retries_with_exponential_backoff(self):
        temporary_failure = fm.NotificationSendError("429", retryable=True)
        notify = mock.Mock(side_effect=[temporary_failure, None])
        save = mock.Mock()

        waiting = fm.deliver_pending_notification(self.state, self.now, notify, save)
        self.assertEqual(waiting["pending_notification"]["attempts"], 1)
        self.assertEqual(
            waiting["pending_notification"]["next_attempt_at"],
            (self.now + dt.timedelta(seconds=fm.NOTIFY_RETRY_BASE_SECONDS)).isoformat(),
        )

        not_due = fm.deliver_pending_notification(
            waiting, self.now + dt.timedelta(seconds=30), notify, save
        )
        self.assertEqual(not_due, waiting)
        self.assertEqual(notify.call_count, 1)

        delivered = fm.deliver_pending_notification(
            waiting,
            self.now + dt.timedelta(seconds=fm.NOTIFY_RETRY_BASE_SECONDS),
            notify,
            save,
        )
        self.assertEqual(notify.call_count, 2)
        self.assertTrue(delivered["incident"]["failure_delivered"])
        self.assertNotIn("pending_notification", delivered)
        self.assertGreaterEqual(save.call_count, 2)

    def test_permanent_failure_is_retried_after_long_interval(self):
        notify = mock.Mock(side_effect=fm.NotificationSendError("400", retryable=False))
        failed = fm.deliver_pending_notification(self.state, self.now, notify, mock.Mock())
        before_due = fm.deliver_pending_notification(
            failed,
            self.now + dt.timedelta(seconds=fm.NOTIFY_PERMANENT_RETRY_SECONDS - 1),
            notify,
            mock.Mock(),
        )
        self.assertEqual(notify.call_count, 1)
        self.assertEqual(before_due, failed)

        notify.side_effect = None
        retried = fm.deliver_pending_notification(
            failed,
            self.now + dt.timedelta(seconds=fm.NOTIFY_PERMANENT_RETRY_SECONDS),
            notify,
            mock.Mock(),
        )

        self.assertEqual(notify.call_count, 2)
        self.assertNotIn("pending_notification", retried)

    def test_recovery_replaces_undelivered_failure_without_sending_stale_alert(self):
        notify = mock.Mock(side_effect=[fm.NotificationSendError("503", True), None])
        save = mock.Mock()
        waiting = fm.deliver_pending_notification(self.state, self.now, notify, save)

        recovered_cronjob = make_cronjob(last_success="2026-12-23T10:05:00Z")
        with mock.patch.object(fm, "SEND_RECOVERY_EMAIL", True):
            recovered = fm.evaluate_outage(
                recovered_cronjob, [], waiting, ts(10, 6)
            )
            self.assertEqual(recovered["pending_notification"]["kind"], "recovery")
            self.assertIn(
                "Kubernetes Job failure: BackoffLimitExceeded",
                recovered["pending_notification"]["failure_type"],
            )
            final = fm.deliver_pending_notification(
                recovered,
                ts(10, 6),
                notify,
                save,
            )

        self.assertEqual(notify.call_count, 2)
        self.assertEqual(final, {})


class StateAndHelperTests(unittest.TestCase):
    def test_watch_treats_cronjob_404_as_missing_but_propagates_api_errors(self):
        missing = urllib.error.HTTPError("https://k8s", 404, "Not Found", None, io.BytesIO(b""))
        with (
            mock.patch.object(fm, "request", side_effect=missing),
            mock.patch.object(fm, "load_state", return_value={}),
            mock.patch.object(fm, "save_state") as save_state,
            mock.patch.object(fm, "deliver_pending_notification", side_effect=lambda state, now: state),
            mock.patch.object(fm, "record_poll_success"),
        ):
            fm.watch_once()
        self.assertEqual(save_state.call_count, 1)
        self.assertEqual(save_state.call_args.args[0]["incident"]["failure_type"], "CronJob missing")

        unavailable = urllib.error.HTTPError("https://k8s", 503, "Unavailable", None, io.BytesIO(b""))
        with mock.patch.object(fm, "request", side_effect=unavailable):
            with self.assertRaises(urllib.error.HTTPError):
                fm.watch_once()

    def test_load_state_fails_clearly_when_configmap_missing(self):
        not_found = urllib.error.HTTPError("https://k8s", 404, "Not Found", None, io.BytesIO(b""))
        with mock.patch.object(fm, "request", side_effect=not_found):
            with self.assertRaisesRegex(RuntimeError, "state ConfigMap.*missing"):
                fm.load_state()

    def test_save_state_only_patches_its_named_configmap(self):
        state = {"incident": {"failure_type": "CronJob missing"}}
        with mock.patch.object(fm, "request", return_value={}) as request:
            fm.save_state(state)
        request.assert_called_once_with(
            f"/api/v1/namespaces/{fm.NAMESPACE}/configmaps/{fm.STATE_CONFIGMAP}",
            "PATCH",
            {"data": {fm.STATE_DATA_KEY: json.dumps(state)}},
        )

    def test_pod_reason_reports_image_pull_and_oom(self):
        image_pull = [
            {"status": {"containerStatuses": [{"state": {"waiting": {"reason": "ImagePullBackOff"}}}]}}
        ]
        oom = [
            {"status": {"containerStatuses": [{"lastState": {"terminated": {"reason": "OOMKilled"}}}]}}
        ]
        self.assertEqual(fm.extract_pod_failure_reason(image_pull), "ImagePullBackOff")
        self.assertEqual(fm.extract_pod_failure_reason(oom), "OOMKilled")

    def test_retry_delay_is_exponential_and_capped(self):
        self.assertEqual(fm.retry_delay(1), 60)
        self.assertEqual(fm.retry_delay(2), 120)
        self.assertEqual(fm.retry_delay(20), fm.NOTIFY_RETRY_MAX_SECONDS)

    def test_send_email_classifies_retryable_and_permanent_errors(self):
        env = {
            "NOTIFY_API_KEY": "ApiKey-v1 test",
            "NOTIFY_FAILURE_EMAIL": "ops@example.com",
            "NOTIFY_FAILURE_TEMPLATE_ID": "tpl-1",
        }
        with mock.patch.dict(fm.os.environ, {}, clear=True):
            with self.assertRaises(fm.NotificationSendError) as ctx:
                fm.send_email("Test", "run-1", ts(10, 0))
            self.assertFalse(ctx.exception.retryable)

        for code, expected_retryable in ((429, True), (503, True), (400, False), (403, False)):
            err = urllib.error.HTTPError("https://notify", code, "err", None, io.BytesIO(b"body"))
            with (
                mock.patch.dict(fm.os.environ, env, clear=False),
                mock.patch.object(fm.urllib.request, "urlopen", side_effect=err),
            ):
                with self.assertRaises(fm.NotificationSendError) as ctx:
                    fm.send_email("Test", "run-1", ts(10, 0))
            self.assertEqual(ctx.exception.retryable, expected_retryable, f"HTTP {code}")

        with (
            mock.patch.dict(fm.os.environ, env, clear=False),
            mock.patch.object(
                fm.urllib.request,
                "urlopen",
                side_effect=ssl.SSLCertVerificationError("bad cert"),
            ),
        ):
            with self.assertRaises(fm.NotificationSendError) as ctx:
                fm.send_email("Test", "run-1", ts(10, 0))
        self.assertFalse(ctx.exception.retryable)

    def test_healthz_endpoint(self):
        server = fm.ThreadingHTTPServer(("127.0.0.1", 0), fm.HealthHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with mock.patch.object(fm, "is_healthy", return_value=True):
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(resp.read(), b"ok")

            with mock.patch.object(fm, "is_healthy", return_value=False):
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz")
                self.assertEqual(ctx.exception.code, 503)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
