"""MongoDB queries. Each returns plain Python values or a DataFrame."""
import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
from pymongo import MongoClient

OVERDUE_DAYS = 55.9       # same limit as spark/limits.json


@st.cache_resource
def db():
    return MongoClient(os.environ["MONGO_URI"], tz_aware=True, serverSelectionTimeoutMS=3000).factory


def since(minutes, line):
    q = {"sent_at": {"$gte": datetime.now(timezone.utc) - timedelta(minutes=minutes)}}
    if line != "All lines":
        q["factory_line"] = line
    return q


def frame(collection, pipeline):
    return pd.DataFrame(list(db()[collection].aggregate(pipeline)))


def latest():
    return db().readings.find_one(sort=[("sent_at", -1)])


def totals(q):
    count = lambda cond: {"$sum": {"$cond": [cond, 1, 0]}}
    r = list(db().readings.aggregate([{"$match": q}, {"$group": {
        "_id": None, "readings": {"$sum": 1}, "alerts": count("$alert"),
        "critical": count({"$eq": ["$severity", "critical"]}),
        "latency_ms": {"$avg": {"$subtract": ["$stored_at", "$sent_at"]}},
        "tp": count({"$and": ["$alert", {"$eq": ["$actual_failure", 1]}]}),
        "fp": count({"$and": ["$alert", {"$eq": ["$actual_failure", 0]}]}),
        "fn": count({"$and": [{"$not": ["$alert"]}, {"$eq": ["$actual_failure", 1]}]}),
        "tn": count({"$and": [{"$not": ["$alert"]}, {"$eq": ["$actual_failure", 0]}]}),
    }}]))
    return r[0] if r else None


def alerts_over_time(q, bin_seconds):
    return frame("alerts", [{"$match": q}, {"$group": {
        "_id": {"t": {"$dateTrunc": {"date": "$sent_at", "unit": "second", "binSize": bin_seconds}},
                "severity": "$severity"}, "alerts": {"$sum": 1}}},
        {"$project": {"_id": 0, "time": "$_id.t", "severity": "$_id.severity", "alerts": 1}}, {"$sort": {"time": 1}}])


def by_line(minutes):
    """Uses the 10-second windows that Spark already aggregated."""
    start = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    return frame("line_metrics", [{"$match": {"window_start": {"$gte": start}}}, {"$group": {
        "_id": "$factory_line", "readings": {"$sum": "$readings"}, "alerts": {"$sum": "$alerts"}}},
        {"$project": {"_id": 0, "line": "$_id", "readings": 1, "alerts": 1}}, {"$sort": {"line": 1}}])


def by_cause(q):
    return frame("alerts", [{"$match": q}, {"$group": {
        "_id": "$cause", "alerts": {"$sum": 1}, "action": {"$first": "$action"},
        "machines": {"$addToSet": "$machine_id"}}},
        {"$project": {"_id": 0, "cause": "$_id", "alerts": 1, "action": 1, "machines": {"$size": "$machines"}}},
        {"$sort": {"alerts": -1, "cause": 1}}])


def work_queue(q, n=15):
    """One row per machine: most alerts first, then highest risk. Cause/action come from its riskiest alert."""
    return frame("alerts", [{"$match": q}, {"$sort": {"risk": -1}}, {"$group": {
        "_id": "$machine_id", "alerts": {"$sum": 1}, "risk": {"$max": "$risk"}, "line": {"$first": "$factory_line"},
        "type": {"$first": "$machine_type"}, "severity": {"$first": "$severity"}, "cause": {"$first": "$cause"},
        "action": {"$first": "$action"}, "last": {"$max": "$sent_at"}}},
        {"$sort": {"alerts": -1, "risk": -1}}, {"$limit": n}])


def compare(q, condition):
    """Alert rate of readings that meet a condition against all the others."""
    r = {d["_id"]: d for d in db().readings.aggregate([{"$match": q}, {"$group": {
        "_id": condition, "n": {"$sum": 1}, "alerts": {"$sum": {"$cond": ["$alert", 1, 0]}}}}])}
    yes, no = r.get(True), r.get(False)
    if not yes or not no or yes["n"] < 100 or not no["alerts"]:
        return None
    return yes["alerts"] / yes["n"], no["alerts"] / no["n"]


def overdue(q):
    return compare(q, {"$gt": ["$days_since_maintenance", OVERDUE_DAYS]})


def heavy_fabric(q):
    return compare(q, {"$in": ["$fabric_type", ["denim", "wool"]]})


def machine_history(machine, minutes):
    return pd.DataFrame(list(db().readings.find(
        {**since(minutes, "All lines"), "machine_id": machine}, sort=[("sent_at", 1)])))


def machines(q):
    return sorted(db().readings.distinct("machine_id", q))
