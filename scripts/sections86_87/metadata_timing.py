"""Per-query IoTDB timing contract shared by all four §8.7 methods."""
import json
import math

PROCESSING = "metadata_processing_seconds"
COMPONENTS = ("selection_seconds", "matching_seconds", "aggregation_seconds")
REQUIRED = (*COMPONENTS, PROCESSING, "total_time_cost_seconds")
TIMINGS = (*REQUIRED, "candidate_seconds")


def native_fields(server_log, query_id):
    """Only accept the native event belonging to this engine query."""
    matches = []
    for line in server_log.splitlines():
        if "JOURNAL_NATIVE:" in line:
            event, _ = json.JSONDecoder().raw_decode(line.split("JOURNAL_NATIVE:", 1)[1].lstrip())
            if str(event.get("query_id")) == str(query_id):
                matches.append(event)
    if len(matches) != 1:
        raise ValueError(f"Expected one native timing event for query {query_id}, got {len(matches)}")
    event = matches[0]
    values = {}
    for key in (*TIMINGS, "candidate_count", "candidate_raw_points"):
        x = event.get(key)
        if type(x) in (int, float) and math.isfinite(x) and x >= 0:
            values[key] = x
    missing = [key for key in REQUIRED if key not in values]
    if missing:
        raise ValueError(f"Missing or invalid timing for query {query_id}: {missing}")
    total = math.fsum(values[k] for k in COMPONENTS)
    if values[PROCESSING] <= 0 or not math.isclose(values[PROCESSING], total, abs_tol=1e-9, rel_tol=1e-12):
        raise ValueError(f"Inconsistent metadata processing timers for query {query_id}")
    return values
