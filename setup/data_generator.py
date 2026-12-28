"""
EduWorld Data Generator

This is a batch-based, fully deterministic generator that supports a fixed seed.

Batch Types
-----------
- batch_0: Creates the initial, full snapshot containing all six tables at the
  complete locked scale.
- batch_1 and later: Creates incremental batches with new purchases, students,
  and clickstream records. These batches may also include status or profile
  updates for existing rows, plus a limited number of new course launches and
  price or discontinuation updates for existing courses.

The categories table is intentionally unchanged in incremental batches because
real category changes are unlikely for this particular business. The
setup/data_loader.py loader treats an empty staged source for a batch as a normal,
expected situation rather than an error.

Referential Integrity
---------------------
Referential integrity is enforced both within each batch and across batches. The
generator_state.json local state file tracks every generated ID, allowing new rows
in an incremental batch to reference rows created in earlier batches safely.

Determinism
-----------
For --seed to produce identical output across runs, machines, and users — not merely
identical choices — two sources of nondeterminism were addressed:

1. IDs
   uuid.uuid4() uses os.urandom(), which provides real operating-system entropy
   and bypasses random.seed(). As a result, every ID differed between runs even
   when the seed was fixed. The seeded_uuid() function below resolves this by
   constructing a valid UUID4 from the seeded random module.

2. Dates
   Calls using real wall-clock time, including datetime.now() and Faker's
   end_date="now", caused the same seed to generate different absolute dates
   depending on the execution date. The --as-of option fixes this by passing an
   explicit reference_now value to every date-producing call.

   Dev/UAT batches omit --as-of and use the real current time to produce fresh,
   realistic data. Integration-test batches provide a fixed --as-of value, making
   --seed plus --as-of sufficient to generate byte-identical output regardless of
   the machine or execution time.

Output and Upload
-----------------
The generator performs no uploads; all output remains local. After a batch is
generated, manually upload its folder to the dev.eduworld.staging volume through
the Databricks workspace UI, and then run setup/data_loader.py to load the data
into the landing layer.

Usage
-----
  pip install faker

  # Dev/UAT: realistic and fresh, but not deterministic (no --as-of):
  python data_generator.py --batch 0 --output-dir ./raw_sources
  python data_generator.py --batch 1 --output-dir ./raw_sources

  # Integration tests: fully deterministic, small, and fast:
  python data_generator.py --batch 0 --seed 42 --as-of 2026-01-01 \\
      --output-dir ./it_batches --state-file ./it_batches/generator_state.json \\
      --n-students 20 --n-purchases 50 --n-courses 15 --n-clickstream 200

Standalone Behavior
-------------------
This script imports no Databricks pipeline code and requires no Databricks runtime.
It models EduWorld's external source systems rather than the pipeline itself.
"""
 
import argparse
import csv
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone 
from faker import Faker
 
fake = Faker()

CATEGORIES = [
    ("CAT_TXT", "Text_Based", None),
    ("CAT_VID", "Video_Based", None),
    ("CAT_APP", "App_Based", None),
    ("CAT_MUL", "Multiform", None)
]
 
INSTRUCTORS = ["DE Front", "Cloud-Go", "Big Data Tutors", "Data Wizards", "MC Engineers", "Computer Science Tuts"]
LEVELS = ["Beginner", "Intermediate", "Advanced", "Expert"]
TOPICS = ["Data Engineering", "Data Analytics", "Machine Learning", "Python", "SQL", "Cloud Computing"]
PAYMENT_METHODS = ["credit_card", "paypal", "stripe", "coupon"]
PURCHASE_STATUS_FLOW = ["pending", "delivered"]
PURCHASE_STATUS_TERMINAL_BRANCHES = ["canceled", "returned"]
LOYALTY_TIERS = ["bronze", "silver", "gold", "platinum"]
RETURN_REASONS = ["wrong_subject", "defective", "not_as_described", "changed_mind"]
EVENT_TYPES = ["page_view", "course_view", "add_to_cart", "remove_from_cart", "checkout_start", "purchase", "search"]
REFERRERS = ["google", "email", "direct", "affiliate"]
DEVICE_TYPES = ["mobile", "desktop", "tablet"]
 
SUBFOLDERS = {
    "students": "students_cdc",
    "purchases": "purchases_cdc",
    "purchase_items": "purchase_items_cdc",
    "courses": "courses",
    "categories": "categories",
    "clickstream": "clickstream"
}
 
 
# ---------------------------------------------------------------------------
# Determinism helper functions
# ---------------------------------------------------------------------------
 
def seeded_uuid() -> str:
    """
    Generate a UUID4-format string using the seeded `random` module rather than
    uuid.uuid4()'s os.urandom() source. This preserves reproducibility because
    uuid.uuid4() bypasses random.seed(), causing IDs to vary between runs even
    when the same seed is used. Downstream ID formats remain unchanged; only the
    source of their random values is different.
    """
    return str(uuid.UUID(int=random.getrandbits(128), version=4))
 
 
def seeded_short_id() -> str:
    """8-char hex suffix for filenames, from the same seeded source."""
    return seeded_uuid().replace("-", "")[:8]
 
 
# ---------------------------------------------------------------------------
# State management (cross-batch referential integrity) helper functions
# ---------------------------------------------------------------------------
 
def load_state(path):
    if os.path.exists(path):
        with open(path, "r") as f:
            return json.load(f)
    return {
        "student_ids": [],
        "course_ids": [],
        "course_skus": {},       # course_id -> sku
        "category_ids": [],
        "purchase_ids": [],
        "purchase_student_ids": {},  # purchase_id -> student_id
        "purchase_status": {},    # purchase_id -> current status
        "next_batch": 0,
    }
 
 
def save_state(path, state):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as f:
        json.dump(state, f, indent=2)
 
 
# ---------------------------------------------------------------------------
# Other helpers
# ---------------------------------------------------------------------------
 
def ts_ms(dt):
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)
 
 
def write_json_lines(path, records):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
 
 
def write_csv(path, fieldnames, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
 
 
def cdc_event(op, after, event_ts, before=None):
    """event_ts is required, on purpose — there is no 'now' fallback anymore.
    Every call site must decide its own timestamp, so forgetting to pass one
    is a loud error, not a silent wall-clock dependency."""
    return {
        "op": op,
        "ts_ms": ts_ms(event_ts),
        "before": before,
        "after": after,
    }
 
 
# ---------------------------------------------------------------------------
# Batch 0 — initial full snapshot
# ---------------------------------------------------------------------------
 
def generate_categories(out_dir, batch_dir):
    rows = [{"category_id": c[0], "category_name": c[1], "parent_category_id": c[2] or "", "is_active": True} for c in CATEGORIES]
    write_csv(os.path.join(batch_dir, SUBFOLDERS["categories"], "categories.csv"),
              ["category_id", "category_name", "parent_category_id", "is_active"], rows)
    return [c[0] for c in CATEGORIES]

 
def generate_courses(batch_dir, category_ids, reference_now, n=300):
    rows = []
    course_ids, course_skus = [], {}
    launch_start = reference_now - timedelta(days=2 * 365)
    launch_end = reference_now - timedelta(days=30)
    for _ in range(n):
        cid = seeded_uuid()
        instructor = random.choice(INSTRUCTORS)
        level = random.choice(LEVELS)
        lesson_count = random.randint(5, 200)
        topic = random.choice(TOPICS)
        sku = f"{instructor[:2].upper()}-{fake.lexify('????').upper()}-{lesson_count}-{topic[:3].upper()}"
        cost = random.randint(10, 120)
        retail = int(cost * random.uniform(1.4, 2.2))
        row = {
            "course_id": cid, 
            "sku": sku,
            "course_name": f"{topic} {fake.word().capitalize()}",
            "instructor": instructor, 
            "level": level, 
            "category_id": random.choice(category_ids),
            "lesson_count": lesson_count, 
            "cost_price": cost, 
            "retail_price": retail,
            "is_active": True, 
            "launch_date": fake.date_between(start_date=launch_start, end_date=launch_end).isoformat(),
        }
        rows.append(row)
        course_ids.append(cid)
        course_skus[cid] = sku
    write_csv(os.path.join(batch_dir, SUBFOLDERS["courses"], "courses.csv"), list(rows[0].keys()), rows)
    courses_by_id = {r["course_id"]: r for r in rows}
    return course_ids, course_skus, courses_by_id
 
 
def generate_students(batch_dir, reference_now, n=8000):
    events = []
    student_ids = []
    reg_start = reference_now - timedelta(days=3 * 365)
    reg_end = reference_now - timedelta(days=30)
    for _ in range(n):
        sid = seeded_uuid()
        reg_date = fake.date_time_between(start_date=reg_start, end_date=reg_end)
        after = {
            "student_id": sid, 
            "email": fake.unique.email(),
            "first_name": fake.first_name(), 
            "last_name": fake.last_name(),
            "phone": fake.msisdn()[:12], 
            "date_of_birth": fake.date_of_birth(minimum_age=18, maximum_age=90).isoformat(),
            "gender": random.choice(["M", "F", "prefer_not_to_say"]),
            "registration_date": reg_date.isoformat(),
            "loyalty_tier": random.choices(LOYALTY_TIERS, weights=[50, 30, 15, 5])[0],
            "address_line1": fake.street_address(), 
            "address_line2": "",
            "city": fake.city(), 
            "state": fake.state_abbr(), 
            "zip_code": fake.zipcode(),
            "country": "US", 
            "is_active": True, 
            "updated_at": reg_date.isoformat(),
        }
        events.append(cdc_event("c", after, event_ts=reg_date))
        student_ids.append(sid)
    write_json_lines(os.path.join(batch_dir, SUBFOLDERS["students"], "students_batch0.json"), events)
    return student_ids
 
 
def generate_purchases_and_items(batch_dir, student_ids, course_ids, course_skus, reference_now, n_purchases=25000):
    purchase_events, item_events = [], []
    purchase_ids = []
    purchase_student, purchase_status = {}, {}
    purchase_start = reference_now - timedelta(days=365)
 
    for _ in range(n_purchases):
        pid = seeded_uuid()
        sid = random.choice(student_ids)
        purchase_date = fake.date_time_between(start_date=purchase_start, end_date=reference_now)
        final_status = random.choices(
            PURCHASE_STATUS_FLOW[1:] + PURCHASE_STATUS_TERMINAL_BRANCHES,
            weights=[80, 10, 10],
        )[0]
        discount_pct = random.choice([0, 0, 0, 0.1, 0.15, 0.2])
        n_items = random.choices([1, 2, 3, 4], weights=[40, 35, 18, 7])[0]
 
        line_total_sum = 0
        items_for_purchase = []
        for _ in range(n_items):
            cid = random.choice(course_ids)
            unit_price = random.randint(15, 120)
            line_total_sum += unit_price
            items_for_purchase.append((cid, unit_price))
 
        discount_amount = round(line_total_sum * discount_pct, 2) if discount_pct else None
        total_amount = round(line_total_sum - (discount_amount or 0), 2)
 
        purchase_after = {
            "purchase_id": pid, 
            "student_id": sid, 
            "purchase_status": final_status,
            "purchase_date": purchase_date.isoformat(), 
            "updated_at": purchase_date.isoformat(),
            "payment_method": random.choice(PAYMENT_METHODS),
            "discount_code": fake.lexify("SAVE???").upper() if discount_pct else None,
            "discount_amount": discount_amount, 
            "total_amount": total_amount,
        }
        purchase_events.append(cdc_event("c", purchase_after, event_ts=purchase_date))
        purchase_ids.append(pid)
        purchase_student[pid] = sid
        purchase_status[pid] = final_status
 
        for cid, unit_price in items_for_purchase:
            item_id = seeded_uuid()
            return_requested = final_status == "returned"
            item_after = {
                "purchase_item_id": item_id, 
                "purchase_id": pid, 
                "course_id": cid,
                "sku": course_skus[cid], 
                "quantity": 1, 
                "unit_price": unit_price,
                "line_total": unit_price, 
                "return_requested": return_requested,
                "return_reason": random.choice(RETURN_REASONS) if return_requested else None,
            }
            item_events.append(cdc_event("c", item_after, event_ts=purchase_date))
 
    write_json_lines(os.path.join(batch_dir, SUBFOLDERS["purchases"], "purchases_batch0.json"), purchase_events)
    write_json_lines(os.path.join(batch_dir, SUBFOLDERS["purchase_items"], "purchase_items_batch0.json"), item_events)
    return purchase_ids, purchase_student, purchase_status
 
 
def generate_clickstream(batch_dir, student_ids, course_ids, purchase_ids, reference_now, n_events=150000, batch_num=0):
    events = []
    event_start = reference_now - timedelta(days=365)
    for _ in range(n_events):
        event_time = fake.date_time_between(start_date=event_start, end_date=reference_now)
        event_type = random.choices(EVENT_TYPES, weights=[35, 25, 12, 4, 6, 8, 10])[0]
        known_student = random.random() < 0.55
        event = {
            "event_id": seeded_uuid(), 
            "session_id": seeded_uuid(),
            "student_id": random.choice(student_ids) if known_student else None,
            "event_type": event_type, 
            "event_timestamp": event_time.isoformat(),
            "course_id": random.choice(course_ids) if event_type in ("course_view", "add_to_cart") else None,
            "page_url": f"/{fake.uri_path()}", 
            "referrer": random.choice(REFERRERS),
            "device_type": random.choice(DEVICE_TYPES),
            "search_term": fake.word() if event_type == "search" else None,
            "purchase_id": random.choice(purchase_ids) if event_type == "purchase" else None,
        }
        events.append(event)

    fname = f"clickstream_batch{batch_num}_{seeded_short_id()}.json"
    write_json_lines(os.path.join(batch_dir, SUBFOLDERS["clickstream"], fname), events)


def generate_batch_0(output_dir, state, reference_now, scale):
    batch_dir = os.path.join(output_dir, "batch_0")
    print("Generating batch_0 — initial full snapshot...")
 
    category_ids = generate_categories(output_dir, batch_dir)
    course_ids, course_skus, course_by_id = generate_courses(
        batch_dir, category_ids, reference_now, n=scale["n_courses"])
    student_ids = generate_students(batch_dir, reference_now, n=scale["n_students"])
    purchase_ids, purchase_student, purchase_status = generate_purchases_and_items(
        batch_dir, student_ids, course_ids, course_skus, reference_now, n_purchases=scale["n_purchases"])
    generate_clickstream(batch_dir, student_ids, course_ids, purchase_ids, reference_now,
                          n_events=scale["n_clickstream"], batch_num=0)
 
    state["category_ids"] = category_ids
    state["course_ids"] = course_ids
    state["course_skus"] = course_skus
    state["courses_by_id"] = course_by_id
    state["student_ids"] = student_ids
    state["purchase_ids"] = purchase_ids
    state["purchase_student"] = purchase_student
    state["purchase_status"] = purchase_status
    state["next_batch"] = 1
    print(f"batch_0 complete: {len(student_ids)} students, {len(purchase_ids)} purchases, "
          f"{len(course_ids)} courses written to {batch_dir}")
    return state
 
 
# ---------------------------------------------------------------------------
# Incremental batches (batch_1 onward) — new rows + a handful of update events
# ---------------------------------------------------------------------------
 
def generate_incremental_batch(output_dir, state, batch_num, reference_now, scale):
    batch_dir = os.path.join(output_dir, f"batch_{batch_num}")
    print(f"Generating batch_{batch_num} — incremental...")
 
    n_new_purchases = scale["n_new_purchases"]
    n_new_students = scale["n_new_students"]
    n_status_updates = scale["n_status_updates"]
    n_profile_updates = scale["n_profile_updates"]
    n_new_courses = scale["n_new_courses"]
    n_course_updates = scale["n_course_updates"]
 
    student_ids = state["student_ids"]
    course_ids = state["course_ids"]
    course_skus = {k: v for k, v in state["course_skus"].items()}
    courses_by_id = {k: dict(v) for k, v in state.get("courses_by_id", {}).items()}
    category_ids = state["category_ids"]
    purchase_ids = state["purchase_ids"]
    purchase_status = state["purchase_status"]
 
    # Generate course changes: a few new course launches and price or
    # discontinuation updates for existing courses. Courses and categories are
    # file-based snapshot sources whose records are upserted by key in Silver.
    # Categories rarely change for this type of business, so no artificial category
    # churn is introduced. Courses change more often through launches, price updates,
    # and discontinuations, which are represented in these generated batches.
    new_course_rows = []
    for _ in range(n_new_courses):
        cid = seeded_uuid()
        instructor = random.choice(INSTRUCTORS)
        level = random.choice(LEVELS)
        lesson_count = random.randint(5, 200)
        topic = random.choice(TOPICS)
        sku = f"{instructor[:2].upper()}-{fake.lexify('????').upper()}-{lesson_count}-{topic[:3].upper()}"
        cost = random.randint(10, 120)
        retail = int(cost * random.uniform(1.4, 2.2))
        row = {
            "course_id": cid, 
            "sku": sku, 
            "course_name": f"{topic} {fake.word().capitalize()}",
            "instructor": instructor, 
            "level": level, 
            "category_id": random.choice(category_ids),
            "lesson_count": lesson_count,  
            "cost_price": cost, 
            "retail_price": retail,
            "is_active": True, 
            "launch_date": reference_now.date().isoformat(),
        }
        new_course_rows.append(row)
        course_ids.append(cid)
        course_skus[cid] = sku
        courses_by_id[cid] = row
 
    updated_course_rows = []
    if courses_by_id:
        existing_ids = list(courses_by_id.keys())
        for cid in random.sample(existing_ids, min(n_course_updates, len(existing_ids))):
            row = dict(courses_by_id[cid])
            if random.random() < 0.7:
                row["retail_price"] = round(row["retail_price"] * random.uniform(0.85, 1.15), 2)
            else:
                row["is_active"] = False
            courses_by_id[cid] = row
            updated_course_rows.append(row)
 
    all_course_changes = new_course_rows + updated_course_rows
    if all_course_changes:
        write_csv(
            os.path.join(batch_dir, SUBFOLDERS["courses"], f"courses_batch{batch_num}.csv"),
            list(all_course_changes[0].keys()),
            all_course_changes,
        )
 
    # New students
    new_student_events = []
    new_student_ids = []
    for _ in range(n_new_students):
        sid = seeded_uuid()
        reg_date = reference_now
        after = {
            "student_id": sid, 
            "email": fake.unique.email(), 
            "first_name": fake.first_name(),
            "last_name": fake.last_name(), 
            "phone": fake.msisdn()[:12],
            "date_of_birth": fake.date_of_birth(minimum_age=18, maximum_age=90).isoformat(),
            "gender": random.choice(["M", "F", "prefer_not_to_say"]),
            "registration_date": reg_date.isoformat(),
            "loyalty_tier": "bronze", 
            "address_line1": fake.street_address(), 
            "address_line2": "",
            "city": fake.city(), 
            "state": fake.state_abbr(), 
            "zip_code": fake.zipcode(),
            "country": "US", 
            "is_active": True
        }
        new_student_events.append(cdc_event("c", after, event_ts=reg_date))
        new_student_ids.append(sid)
 
    # Profile update events on existing students (loyalty tier bump, address change)
    update_student_events = []
    for sid in random.sample(new_student_ids, min(n_profile_updates, len(new_student_ids))):
        update_student_events.append(cdc_event("u", {
            "student_id": sid, 
            "loyalty_tier": random.choice(LOYALTY_TIERS),
            "updated_at": reference_now.isoformat(),
        }, event_ts=reference_now))
 
    write_json_lines(os.path.join(batch_dir, SUBFOLDERS["students"], f"students_batch{batch_num}.json"),
                      new_student_events + update_student_events)
 
    # New purchases (against existing + new students) + their items
    all_students_for_new_purchases = student_ids + new_student_ids
    purchase_events, item_events = [], []
    new_purchase_ids = []
    for _ in range(n_new_purchases):
        pid = seeded_uuid()
        sid = random.choice(all_students_for_new_purchases)
        purchase_date = reference_now
 
        items_for_purchase = []
        for _ in range(random.choices([1, 2, 3], weights=[40, 35, 25])[0]):
            pid = random.choice(course_ids)
            unit_price = random.randint(15, 120)
            items_for_purchase.append((pid, unit_price))
        purchase_total = round(sum(li[1] for li in items_for_purchase), 2)
 
        after = {
            "purchase_id": pid, 
            "student_id": sid, 
            "purchase_status": "pending",
            "purchase_date": purchase_date.isoformat(), 
            "updated_at": purchase_date.isoformat(),
            "payment_method": random.choice(PAYMENT_METHODS),
            "discount_code": None, 
            "discount_amount": None,
            "total_amount": purchase_total,
        }
        purchase_events.append(cdc_event("c", after, event_ts=purchase_date))
        new_purchase_ids.append(pid)
        purchase_status[pid] = "pending"
 
        for pid, unit_price in items_for_purchase:
            item_events.append(cdc_event("c", {
                "purchase_item_id": seeded_uuid(), 
                "purchase_id": pid, 
                "course_id": cid,
                "sku": course_skus[cid], 
                "quantity": 1,
                "unit_price": unit_price, 
                "line_total": unit_price,
                "return_requested": False, 
                "return_reason": None,
            }, event_ts=purchase_date))
 
    # Advance purchases from pending to delivered. Apply an offset within a realistic
    # one-to-four-day fulfillment window relative to reference_now, rather than
    # placing every update exactly at reference_now.
    status_update_events = []
    candidates = [pid for pid, st in purchase_status.items() if st == "pending"]
    for pid in random.sample(candidates, min(n_status_updates, len(candidates))):
        current = purchase_status[pid]
        next_status = PURCHASE_STATUS_FLOW[min(PURCHASE_STATUS_FLOW.index(current) + 1, len(PURCHASE_STATUS_FLOW) - 1)] \
            if current in PURCHASE_STATUS_FLOW else current
        update_ts = reference_now - timedelta(days=random.randint(0, 3), hours=random.randint(0, 23))
        status_update_events.append(cdc_event("u", {
            "purchase_id": pid, 
            "purchase_status": next_status,
            "updated_at": update_ts.isoformat(),
        }, event_ts=update_ts))
        purchase_status[pid] = next_status
 
    write_json_lines(os.path.join(batch_dir, SUBFOLDERS["purchases"], f"purchases_batch{batch_num}.json"),
                      purchase_events + status_update_events)
    write_json_lines(os.path.join(batch_dir, SUBFOLDERS["purchase_items"], f"purchase_items_batch{batch_num}.json"),
                      item_events)
 
    # A day's worth of new clickstream + one new inventory snapshot day
    generate_clickstream(batch_dir, all_students_for_new_purchases, course_ids, purchase_ids + new_purchase_ids,
                          reference_now, n_events=scale["n_clickstream_incremental"], batch_num=batch_num)
 
    state["student_ids"] = student_ids + new_student_ids
    state["purchase_ids"] = purchase_ids + new_purchase_ids
    state["purchase_status"] = purchase_status
    state["course_ids"] = course_ids
    state["course_skus"] = course_skus
    state["courses_by_id"] = courses_by_id
    state["next_batch"] = batch_num + 1
    print(f"batch_{batch_num} complete: {n_new_students} new students, {n_new_purchases} new purchases    , "
          f"{len(status_update_events)} status updates, {len(update_student_events)} profile updates, "
          f"{len(new_course_rows)} new courses, {len(updated_course_rows)} course updates "
          f"(categories: unchanged, by design — see docstring)")
    return state
 
 
# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
 
def parse_as_of(value):
    """Accepts 'YYYY-MM-DD' or a full ISO datetime. Always returned as UTC."""
    if value is None:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        raise SystemExit(f"--as-of value '{value}' is not a valid ISO date/datetime, e.g. 2026-01-01")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt
 
 
def main():
    parser = argparse.ArgumentParser(description="EduWorld batch-based data generator")
    parser.add_argument("--batch", type=int, required=True, help="Batch number: 0 for initial full snapshot, 1+ for incremental")
    parser.add_argument("--output-dir", default="./raw_sources", help="Local directory to write generated files into")
    parser.add_argument("--state-file", default="./generator_state.json", help="Path to the state file tracking IDs across batches")
    parser.add_argument("--seed", type=int, default=None,
                         help="Random seed. Required (along with --as-of) for deterministic, reproducible batches.")
    parser.add_argument("--as-of", default=None,
                         help="Fixed reference date/time (ISO format, e.g. 2026-01-01), for deterministic batches. "
                              "Omit for dev/UAT batches — defaults to real current time.")
 
    # Scale — defaults match the locked dev/UAT scale. Override with small values
    # for integration-test batches.
    parser.add_argument("--n-students", type=int, default=8000, help="batch_0 only")
    parser.add_argument("--n-purchases", type=int, default=25000, help="batch_0 only")
    parser.add_argument("--n-courses", type=int, default=300, help="batch_0 only")
    parser.add_argument("--n-clickstream", type=int, default=150000, help="batch_0 only")
    parser.add_argument("--n-new-purchases", type=int, default=200, help="incremental batches only")
    parser.add_argument("--n-new-students", type=int, default=50, help="incremental batches only")
    parser.add_argument("--n-status-updates", type=int, default=150, help="incremental batches only")
    parser.add_argument("--n-profile-updates", type=int, default=50, help="incremental batches only")
    parser.add_argument("--n-new-courses", type=int, default=3, help="incremental batches only")
    parser.add_argument("--n-course-updates", type=int, default=10, help="incremental batches only")
    parser.add_argument("--n-clickstream-incremental", type=int, default=5000, help="incremental batches only")
 
    args = parser.parse_args()
 
    if args.seed is not None:
        random.seed(args.seed)
        Faker.seed(args.seed)
 
    reference_now = parse_as_of(args.as_of)
    if args.as_of is None:
        print("No --as-of given — using real current time. This batch will NOT be reproducible run to run.")
    if args.seed is None:
        print("No --seed given — this batch will NOT be reproducible run to run.")
 
    scale = {
        "n_students": args.n_students, 
        "n_purchases": args.n_purchases, 
        "n_courses": args.n_courses,
        "n_clickstream": args.n_clickstream, 
        "n_new_purchases": args.n_new_purchases, 
        "n_new_students": args.n_new_students,
        "n_status_updates": args.n_status_updates, 
        "n_profile_updates": args.n_profile_updates,
        "n_new_courses": args.n_new_courses, 
        "n_course_updates": args.n_course_updates,
        "n_clickstream_incremental": args.n_clickstream_incremental,
    }
 
    state = load_state(args.state_file)
 
    if args.batch == 0:
        state = generate_batch_0(args.output_dir, state, reference_now, scale)
    else:
        if not state.get("student_ids"):
            raise SystemExit(f"No state found at {args.state_file} — run --batch 0 first before generating incremental batches.")
        state = generate_incremental_batch(args.output_dir, state, args.batch, reference_now, scale)
 
    save_state(args.state_file, state)
 
    print(f"\nBatch {args.batch} written locally to {os.path.join(args.output_dir, f'batch_{args.batch}')}")
    print("Next: manually upload this batch folder into the dev.stepright.staging volume, "
          "then run setup/02_data_loader.py.")
 
 
if __name__ == "__main__":
    main()
 