"""Cluster bump: read a failed run's logs until a bump pattern shows up, since logs reach Yeedu some time after the run ends."""

import time

from airflow.models import Variable

# Logs are read every 15 seconds for up to 240 seconds; the Variable below changes the limit without a new release
LOG_POLL_INTERVAL_SECONDS = 15
LOG_WAIT_MAX_SECONDS = 240
LOG_WAIT_VARIABLE = "yeedu_cluster_bump_log_wait_seconds"


def log_wait_max_seconds(log) -> int:
    """The longest wait for a bump pattern: the Variable when it holds a whole number 0 or more, else 240."""
    try:
        value = Variable.get(LOG_WAIT_VARIABLE, default_var=None)
        if value not in (None, ""):
            seconds = int(value)
            if seconds >= 0:
                return seconds
            log.warning(f"{LOG_WAIT_VARIABLE} must be 0 or more, using {LOG_WAIT_MAX_SECONDS} seconds")
    except Exception as e:
        log.warning(f"Could not read {LOG_WAIT_VARIABLE} ({e}), using {LOG_WAIT_MAX_SECONDS} seconds")
    return LOG_WAIT_MAX_SECONDS


def wait_for_bump_pattern(read_texts, pattern, run_id, log) -> bool:
    """
    True as soon as one text from read_texts() matches pattern; False when the wait limit passes first.
    read_texts is a generator (workflow errors, stderr, stdout), so later logs are read only when earlier ones do not match.
    """
    max_wait = log_wait_max_seconds(log)
    deadline = time.monotonic() + max_wait
    first_read = True
    while True:
        try:
            if any(pattern.search(text or "") for text in read_texts()):
                return True
        except Exception as e:
            log.warning(f"Could not read the logs of run {run_id} for the cluster bump check: {e}")

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            log.info(f"No cluster bump pattern in the logs of run {run_id} after {max_wait} seconds")
            return False
        if first_read:
            log.info(
                f"No cluster bump pattern in the logs of run {run_id} yet; reading them every "
                f"{LOG_POLL_INTERVAL_SECONDS} seconds for up to {max_wait} seconds")
            first_read = False
        time.sleep(min(LOG_POLL_INTERVAL_SECONDS, remaining))
