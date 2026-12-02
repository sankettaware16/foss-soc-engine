"""
test_template.py — every golden event fits the Elasticsearch index template.

generate_template.py types each field from the RULE text alone (a mapping
target, its |int / |float / |flattened hint, a suffix heuristic). It cannot
see the values the engine really emits, so a rule can produce a value its own
template cannot index — found in review: a json_map rule copying a whole JSON
object into a field the template typed `keyword`. Elasticsearch rejects every
such document; Logstash logs a 400 and drops it, so events vanish silently.

This check closes that gap without an Elasticsearch: it walks every event in
every tests/samples/*/expected.ndjson against the committed
elasticsearch/soc-index-template.json and applies Elasticsearch's own rules
per field type:

  object (properties)  value must be an object          else: REJECTED
  flattened            value must be an object          else: REJECTED
  keyword              string / number / boolean        object: REJECTED
  ip                   a valid IPv4/IPv6 address         else: DROPPED
  long, float, ...     a number or numeric string       else: DROPPED
  boolean              true/false/"true"/"false"/""     else: DROPPED
  date                 ISO-8601 or epoch milliseconds   else: DROPPED

REJECTED = the whole document is refused. DROPPED = the template sets
index.mapping.ignore_malformed, so Elasticsearch keeps the document but
silently leaves that one field out (it is not searchable). Both fail here.
Arrays are checked item by item (Elasticsearch flattens arrays of arrays).
Fields the template does not list are dynamically mapped and not checked.

No Kafka/Redis/Elasticsearch needed. Run:  python3 test_template.py
"""
import glob
import ipaddress
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TEMPLATE = os.path.join(HERE, "elasticsearch", "soc-index-template.json")
SAMPLES = os.path.join(HERE, "tests", "samples")

_NUMERIC = {"long", "integer", "short", "byte", "unsigned_long",
            "float", "double", "half_float", "scaled_float"}
# strict_date_optional_time (Elasticsearch's default date format)
_ISO_DATE = re.compile(
    r"^\d{4}(-\d{2}(-\d{2}(T\d{2}(:\d{2}(:\d{2}([.,]\d{1,9})?)?)?"
    r"(Z|[+-]\d{2}(:?\d{2})?)?)?)?)?$")


def _is_number(v):
    if isinstance(v, bool):
        return False
    if isinstance(v, (int, float)):
        return True
    if isinstance(v, str):
        try:
            float(v)
            return True
        except ValueError:
            return False
    return False


def check_leaf(value, ftype):
    """Problem text for one non-list value against a leaf type, or None."""
    if ftype == "flattened":
        if not isinstance(value, dict):
            return (f"REJECTED: {type(value).__name__} into a flattened field "
                    f"(Elasticsearch accepts only an object there)")
        return None
    if isinstance(value, dict):
        hint = ("; if the rule copies a whole JSON object, mark the mapping "
                "target `|flattened`" if ftype == "keyword" else "")
        return (f"REJECTED: object into a {ftype} field "
                f"(Elasticsearch refuses the whole document){hint}")
    if ftype == "ip":
        try:
            ipaddress.ip_address(str(value))
            return None
        except ValueError:
            return f"DROPPED: {value!r} is not an IP address (ip field)"
    if ftype in _NUMERIC:
        return None if _is_number(value) else \
            f"DROPPED: {value!r} is not a number ({ftype} field)"
    if ftype == "boolean":
        return None if value in (True, False, "true", "false", "") else \
            f"DROPPED: {value!r} is not a boolean"
    if ftype == "date":
        if _is_number(value) or (isinstance(value, str)
                                 and _ISO_DATE.match(value)):
            return None
        return f"DROPPED: {value!r} is not an ISO-8601 date or epoch millis"
    return None  # keyword and anything else accepts scalars


def walk(value, mapping, path, problems):
    """Check `value` against its template `mapping` node (None = unlisted)."""
    if mapping is None or value is None:
        return
    if isinstance(value, list):
        for item in value:
            walk(item, mapping, path, problems)
        return
    if "properties" in mapping:
        if not isinstance(value, dict):
            problems.append((path, f"REJECTED: {type(value).__name__} "
                                   f"{value!r} where the template expects "
                                   f"an object"))
            return
        props = mapping["properties"]
        for key, sub in value.items():
            walk(sub, props.get(key), f"{path}.{key}" if path else key,
                 problems)
        return
    problem = check_leaf(value, mapping.get("type", "object"))
    if problem:
        problems.append((path, problem))


def main():
    with open(TEMPLATE, encoding="utf-8") as f:
        root = {"properties": json.load(f)["template"]["mappings"]["properties"]}

    failed = 0
    events = 0
    for exp in sorted(glob.glob(os.path.join(SAMPLES, "*", "expected.ndjson"))):
        name = os.path.basename(os.path.dirname(exp))
        found = {}  # (field, problem) -> first line number
        with open(exp, encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                ev = json.loads(line)
                if "__summary__" in ev:
                    continue
                events += 1
                problems = []
                walk(ev, root, "", problems)
                for p in problems:
                    found.setdefault(p, lineno)
        if found:
            failed += 1
            print(f"[FAIL] {name}")
            for (field, problem), lineno in found.items():
                print(f"   {field}: {problem}  (expected.ndjson line {lineno})")
        else:
            print(f"[PASS] {name}")

    print("-" * 60)
    if failed:
        print(f"{failed} sample(s) emit values the index template cannot index. "
              f"Fix the rule (or its |hint), then run "
              f"`python3 elasticsearch/generate_template.py`.")
        return 1
    print(f"all {events} golden events fit the index template")
    return 0


if __name__ == "__main__":
    sys.exit(main())
