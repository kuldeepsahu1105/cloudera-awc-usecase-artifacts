"""Read-only, parameterized queries for the workbench workflows."""

from datetime import date
import logging
import os
import auth

PAGE_SIZE = 25
LOG = logging.getLogger("axon-workbench")
# A branch ID may have several names in Glue. Avoid multiplying fact rows or
# choosing an arbitrary name when the source has conflicting branch records.
BRANCH_LOOKUP = """(
    SELECT branch_id, CASE
        WHEN count(DISTINCT branch_name) = 1 THEN min(branch_name)
        WHEN count(DISTINCT branch_name) > 1 THEN 'Multiple branch names'
        ELSE NULL
    END AS branch_name
    FROM glue.branch_management_db.branches GROUP BY branch_id
) b"""
WORKFLOWS = {
    "service": {
        "from": f"glue.core_banking_db.feedback f LEFT JOIN {BRANCH_LOOKUP} ON f.branch_id = b.branch_id",
        "select": "f.feedback_id, f.branch_id, b.branch_name, f.customer_id, f.feedback_type, f.feedback_rating, f.feedback_status, f.feedback_comment, f.feedback_date",
        "search": ["f.feedback_comment", "f.feedback_type", "b.branch_name", "f.customer_id", "f.feedback_id"],
        "status": "f.feedback_status", "date": "f.feedback_date", "branch": "f.branch_id", "branch_search": "f.branch_id",
        "category": "f.feedback_status", "secondary": "f.feedback_type", "id": "f.feedback_id",
        "sort": {"date": "f.feedback_date", "branch": "b.branch_name", "type": "f.feedback_type", "status": "f.feedback_status", "customer": "f.customer_id", "rating": "f.feedback_rating"},
    },
    "customers": {
        "from": "glue.core_banking_db.customer c",
        "select": "c.customer_id, c.first_name, c.last_name, c.customer_status, c.customer_type, c.kyc_status, c.city, c.created_at",
        "search": ["c.customer_id", "c.first_name", "c.last_name", "c.city"],
        "status": "c.customer_status", "date": "c.created_at", "branch_exists": "c.customer_id",
        "category": "c.customer_status", "secondary": "c.customer_type", "id": "c.customer_id",
        "sort": {"date": "c.created_at", "name": "c.first_name", "status": "c.customer_status", "type": "c.customer_type", "kyc": "c.kyc_status", "city": "c.city"},
    },
    "transactions": {
        "from": 'glue.core_banking_db."transaction" t',
        "select": "t.transaction_id, t.account_number, t.transaction_date, t.transaction_type, t.transaction_status, t.transaction_mode, t.amount, t.currency_type, t.branch_id, t.description, t.transaction_reference_id",
        "search": ["t.transaction_id", "t.account_number", "t.transaction_type", "t.transaction_reference_id", "t.description"],
        "status": "t.transaction_status", "date": "t.transaction_date", "branch": "t.branch_id",
        "category": "t.transaction_type", "secondary": "t.transaction_status", "id": "t.transaction_id",
        "sort": {"date": "t.transaction_date", "id": "t.transaction_id", "account": "t.account_number", "type": "t.transaction_type", "status": "t.transaction_status", "amount": "t.amount"},
    },
    "campaigns": {
        "from": "glue.campaign_details.campaign_details c INNER JOIN glue.campaign_details.sales_seasonality s ON c.seasonid = s.seasonid",
        "select": "c.campaignid, c.campaignname, c.channel, c.status, c.startdate, c.enddate, c.budget, c.seasonid, s.seasonname, s.salesvolume, s.revenuegenerated, s.customerretentionrate",
        "search": ["c.campaignid", "c.campaignname", "c.channel", "s.seasonname"],
        "status": "c.status", "date": "c.startdate",
        "category": "c.channel", "secondary": "s.seasonname", "id": "c.campaignid",
        "sort": {"date": "c.startdate", "name": "c.campaignname", "channel": "c.channel", "status": "c.status", "season": "s.seasonname", "budget": "c.budget"},
    },
    "operations": {
        "from": f"glue.branch_management_db.daily_operations o LEFT JOIN {BRANCH_LOOKUP} ON o.branch_id = b.branch_id",
        "select": "o.operation_id, o.branch_id, b.branch_name, o.operation_date, o.customers_served, o.transactions_processed, o.staff_count, o.operational_cost",
        "search": ["o.operation_id", "o.branch_id", "b.branch_name"],
        "date": "o.operation_date", "branch": "o.branch_id", "branch_search": "o.branch_id",
        "category": "concat(coalesce(b.branch_name, 'Branch'), ' · ID ', coalesce(cast(o.branch_id AS varchar), 'Unknown'))", "secondary": "o.operation_date", "id": "o.operation_id",
        "sort": {"date": "o.operation_date", "branch": "b.branch_name", "customers": "o.customers_served", "transactions": "o.transactions_processed", "staff": "o.staff_count"},
    },
}

DETAILS = {
    "service": {
        "customer": ("SELECT customer_id, first_name, last_name, customer_status, customer_type, kyc_status, city FROM glue.core_banking_db.customer WHERE customer_id = ? LIMIT 25", "customer_id"),
        "calls": ("SELECT interactionid, customerid, calltype, interactiondate, issueresolved, satisfactionrating FROM glue.callcenter_data_s3.callcenter_interaction WHERE customerid = ? ORDER BY interactiondate DESC LIMIT 25", "customer_id"),
    },
    "customers": {
        "accounts": ("SELECT account_id, account_number, account_type, account_status, balance, currency_type, branch_id FROM glue.core_banking_db.account WHERE customer_id = ? ORDER BY account_id LIMIT 25", "customer_id"),
        "transactions": ('SELECT t.transaction_id, t.account_number, t.transaction_date, t.transaction_type, t.transaction_status, t.amount, t.currency_type, t.branch_id FROM glue.core_banking_db."transaction" t WHERE EXISTS (SELECT 1 FROM glue.core_banking_db.account a WHERE a.customer_id = ? AND a.account_number = t.account_number) ORDER BY t.transaction_date DESC, t.transaction_id LIMIT 25', "customer_id"),
        "feedback": ("SELECT feedback_id, branch_id, feedback_date, feedback_type, feedback_status, feedback_comment FROM glue.core_banking_db.feedback WHERE customer_id = ? ORDER BY feedback_date DESC LIMIT 25", "customer_id"),
        "calls": ("SELECT interactionid, customerid, calltype, interactiondate, issueresolved, satisfactionrating FROM glue.callcenter_data_s3.callcenter_interaction WHERE customerid = ? ORDER BY interactiondate DESC LIMIT 25", "customer_id"),
    },
    "transactions": {
        "accounts": ("SELECT account_id, account_number, customer_id, account_type, account_status, balance, currency_type, branch_id FROM glue.core_banking_db.account WHERE account_number = ? ORDER BY account_id LIMIT 25", "account_number"),
    },
    "campaigns": {
        "enrollments": ("SELECT customer_campaign_id, customer_id, enrolled_at FROM glue.campaign_details.customer_campaign WHERE campaign_id = ? ORDER BY enrolled_at DESC LIMIT 25", "campaignid"),
        "performance": ("SELECT performanceid, salesvolume, revenuegenerated, conversionrate, totalresponses FROM glue.campaign_details.campaign_performance WHERE campaignid = ? ORDER BY performanceid LIMIT 25", "campaignid"),
    },
    "operations": {
        "tasks": ("SELECT task_id, task_name, status, priority, due_date FROM glue.task_management_db.tasks WHERE branch_id = ? ORDER BY due_date DESC LIMIT 25", "branch_id"),
        "transactions": ('SELECT transaction_id, transaction_date, transaction_type, transaction_status, amount, currency_type FROM glue.core_banking_db."transaction" WHERE branch_id = ? ORDER BY transaction_date DESC LIMIT 25', "branch_id"),
    },
}


def parse_filters(workflow, params):
    if workflow not in WORKFLOWS:
        raise ValueError("Unknown workflow")
    spec = WORKFLOWS[workflow]
    filters = {name: params.get(name, "").strip() for name in ("q", "status", "branch", "from", "to")}
    filters["customer_id"] = params.get("customer_id", "").strip()
    if filters["customer_id"] and (workflow != "customers" or not filters["customer_id"].isdigit() or len(filters["customer_id"]) > 10 or int(filters["customer_id"]) > 2147483647):
        raise ValueError("Invalid customer ID")
    if len(filters["q"]) > 120 or len(filters["status"]) > 120:
        raise ValueError("Search and status are limited to 120 characters")
    if filters["branch"] and (not filters["branch"].isdigit() or len(filters["branch"]) > 9):
        raise ValueError("Branch ID must be a non-negative integer")
    if filters["branch"] and not ("branch" in spec or "branch_exists" in spec):
        raise ValueError("Branch filter is not available for this workflow")
    if filters["status"] and "status" not in spec:
        raise ValueError("Status filter is not available for this workflow")
    for key in ("from", "to"):
        if filters[key]:
            try:
                date.fromisoformat(filters[key])
            except ValueError as exc:
                raise ValueError("Dates must use YYYY-MM-DD") from exc
            if len(filters[key]) != 10:
                raise ValueError("Dates must use YYYY-MM-DD")
    if filters["from"] and filters["to"] and filters["from"] > filters["to"]:
        raise ValueError("Start date must not be after end date")
    try:
        page = int(params.get("page", "0"))
    except ValueError as exc:
        raise ValueError("Invalid page") from exc
    if page < 0 or page > 400:
        raise ValueError("Page out of range")
    filters["page"] = page
    filters["sort"] = params.get("sort", "date")
    filters["direction"] = params.get("direction", "desc").lower()
    if filters["sort"] not in spec["sort"] or filters["direction"] not in ("asc", "desc"):
        raise ValueError("Invalid sort")
    return filters


def where_clause(spec, filters):
    clauses, values = [], []
    if filters["q"]:
        search_clauses = [f"strpos(lower(coalesce(cast({column} AS varchar), '')), lower(?)) > 0" for column in spec["search"]]
        values.extend([filters["q"]] * len(spec["search"]))
        if "branch_search" in spec:
            search_clauses.append(f"EXISTS (SELECT 1 FROM glue.branch_management_db.branches bn WHERE bn.branch_id = {spec['branch_search']} AND strpos(lower(coalesce(bn.branch_name, '')), lower(?)) > 0)")
            values.append(filters["q"])
        clauses.append("(" + " OR ".join(search_clauses) + ")")
    if filters["status"]:
        clauses.append(f"lower(coalesce({spec['status']}, '')) = lower(?)")
        values.append(filters["status"])
    if filters["customer_id"]:
        clauses.append("c.customer_id = ?")
        values.append(int(filters["customer_id"]))
    if filters["branch"]:
        if "branch" in spec:
            clauses.append(f"{spec['branch']} = ?")
        else:
            clauses.append(f"EXISTS (SELECT 1 FROM glue.core_banking_db.account a WHERE a.customer_id = {spec['branch_exists']} AND a.branch_id = ?)")
        values.append(int(filters["branch"]))
    for key, op in (("from", ">="), ("to", "<=")):
        if filters[key]:
            clauses.append(f"substr({spec['date']}, 1, 10) {op} ?")
            values.append(filters[key])
    return (" WHERE " + " AND ".join(clauses) if clauses else ""), values


def connection():
    host, user = (os.environ.get(name) for name in ("TRINO_HOST", "TRINO_USER"))
    if not all((host, user)):
        raise ValueError("TRINO_HOST and TRINO_USER are required")
    token = auth.access_token()
    import trino
    return trino.dbapi.connect(host=host, port=int(os.environ.get("TRINO_PORT", "443")), user=user,
        auth=trino.auth.JWTAuthentication(token), http_scheme="https",
        verify=os.environ.get("TRINO_CA_BUNDLE") or True, request_timeout=30)


def query(cursor, sql, values=()):
    cursor.execute(sql, list(values))
    names = [col[0].lower() for col in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def chart_query(cursor, spec, category, where, values):
    return query(cursor, f"SELECT coalesce(cast({category} AS varchar), 'Unknown') AS label, count(*) AS value FROM {spec['from']}{where} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 8", values)


def trend_query(cursor, spec, where, values):
    day = f"try_cast(substr(cast({spec['date']} AS varchar), 1, 10) AS date)"
    rows = query(cursor, f"SELECT {day} AS day, count(*) AS value FROM {spec['from']}{where} GROUP BY 1 HAVING {day} IS NOT NULL ORDER BY 1 DESC LIMIT 14", values)
    return list(reversed(rows))


def heatmap_query(cursor, spec, where, values, chart, secondary_chart):
    if not chart or not secondary_chart:
        return []
    primary = f"coalesce(cast({spec['category']} AS varchar), 'Unknown')"
    secondary = f"coalesce(cast({spec['secondary']} AS varchar), 'Unknown')"
    first = [item["label"] for item in chart]
    second = [item["label"] for item in secondary_chart]
    where += " AND " if where else " WHERE "
    where += f"{primary} IN ({', '.join('?' for _ in first)}) AND {secondary} IN ({', '.join('?' for _ in second)})"
    return query(cursor, f"SELECT {primary} AS category, {secondary} AS series, count(*) AS value FROM {spec['from']}{where} GROUP BY 1, 2", [*values, *first, *second])


def data_source(params):
    source = params.get("source") or os.environ.get("AXON_DATA_SOURCE", "trino")
    source = source.lower()
    if source not in ("trino", "sample"):
        raise ValueError("Data source must be trino or sample")
    return source


def load_workflow(workflow, params):
    spec = WORKFLOWS[workflow]
    filters = parse_filters(workflow, params)
    if data_source(params) == "sample":
        return sample_workflow(workflow, filters)
    where, values = where_clause(spec, filters)
    conn = connection()
    try:
        cursor = conn.cursor()
        try:
            total = query(cursor, f"SELECT count(*) AS total FROM {spec['from']}{where}", values)[0]["total"]
            chart = chart_query(cursor, spec, spec["category"], where, values)
            secondary_chart = chart_query(cursor, spec, spec["secondary"], where, values)
            analytics, analytics_errors = {}, {}
            for name, get_data in (
                ("trend", lambda: trend_query(cursor, spec, where, values)),
                ("heatmap", lambda: heatmap_query(cursor, spec, where, values, chart, secondary_chart)),
            ):
                try:
                    analytics[name] = get_data()
                except Exception:
                    LOG.exception("Unable to load %s for %s", name, workflow)
                    analytics_errors[name] = "Unavailable. Check server logs and table permissions."
            order = spec["sort"][filters["sort"]]
            direction = filters["direction"].upper()
            rows = query(cursor, f"SELECT {spec['select']} FROM {spec['from']}{where} ORDER BY {order} {direction} NULLS LAST, {spec['id']} OFFSET {filters['page'] * PAGE_SIZE} LIMIT {PAGE_SIZE}", values)
            return {"source": "trino", "rows": rows, "chart": chart, "secondary_chart": secondary_chart, "analytics": analytics, "analytics_errors": analytics_errors, "total": total, "page": filters["page"], "page_size": PAGE_SIZE}
        finally:
            cursor.close()
    finally:
        conn.close()


def load_details(workflow, params):
    if workflow not in DETAILS:
        raise ValueError("Unknown workflow")
    try:
        record_id = int(params["id"])
    except (ValueError, KeyError) as exc:
        raise ValueError("A numeric record ID is required") from exc
    if record_id < 0 or record_id > 2147483647:
        raise ValueError("Record ID out of range")
    if data_source(params) == "sample":
        return {"source": "sample", "sections": sample_details(workflow, record_id)}
    conn = connection()
    try:
        cursor = conn.cursor()
        try:
            sections, errors = {}, {}
            for name, (sql, _) in DETAILS[workflow].items():
                try:
                    sections[name] = query(cursor, sql, [record_id])
                except Exception:
                    LOG.exception("Unable to load %s related records for %s", name, workflow)
                    errors[name] = "Unavailable. Check server logs and table permissions."
            return {"source": "trino", "sections": sections, "section_errors": errors}
        finally:
            cursor.close()
    finally:
        conn.close()


SAMPLE_TRANSACTIONS = [
    {"transaction_id": 2001, "account_number": 73001, "transaction_date": "2026-11-18", "transaction_type": "Deposit", "transaction_status": "Completed", "transaction_mode": "Branch", "amount": 125, "currency_type": "USD", "branch_id": 12, "description": "Cash deposit", "transaction_reference_id": "DEMO-2001"},
    {"transaction_id": 2002, "account_number": 73001, "transaction_date": "2026-11-19", "transaction_type": "Withdrawal", "transaction_status": "Pending", "transaction_mode": "Online", "amount": 40, "currency_type": "USD", "branch_id": 12, "description": "Online withdrawal", "transaction_reference_id": "DEMO-2002"},
]


def sample_workflow(workflow, filters):
    from app import SAMPLE
    rows = {
        "service": SAMPLE["feedback"],
        "campaigns": SAMPLE["campaigns"],
        "customers": [{"customer_id": 1008, "first_name": "Avery", "last_name": "Patel", "customer_status": "Active", "customer_type": "Individual", "kyc_status": "Verified", "city": "Harbor Point", "created_at": "2026-10-01"}],
        "transactions": SAMPLE_TRANSACTIONS,
        "operations": [{"operation_id": "OP-41", "branch_id": 12, "branch_name": "Harbor Point", "operation_date": "2026-11-18", "customers_served": 45, "transactions_processed": 70, "staff_count": 8, "operational_cost": 1200}],
    }[workflow]
    fields = {
        "service": ("feedback_status", "feedback_date", "branch_id"),
        "customers": ("customer_status", "created_at", None),
        "transactions": ("transaction_status", "transaction_date", "branch_id"),
        "campaigns": ("status", "startdate", None),
        "operations": (None, "operation_date", "branch_id"),
    }
    status_key, date_key, branch_key = fields[workflow]
    def matches(row):
        if filters["customer_id"] and str(row.get("customer_id")) != filters["customer_id"]:
            return False
        if filters["q"] and not any(filters["q"].lower() in str(v).lower() for v in row.values() if v is not None):
            return False
        if filters["status"] and str(row.get(status_key, "")).lower() != filters["status"].lower():
            return False
        if filters["branch"] and str(row.get(branch_key, 12 if workflow == "customers" else "")) != filters["branch"]:
            return False
        when = str(row.get(date_key) or "")[:10]
        return (not filters["from"] or when >= filters["from"]) and (not filters["to"] or when <= filters["to"])
    filtered = [row for row in rows if matches(row)]
    sort_key = {
        "service": {"date": "feedback_date", "branch": "branch_name", "type": "feedback_type", "status": "feedback_status", "customer": "customer_id", "rating": "feedback_rating"},
        "customers": {"date": "created_at", "name": "first_name", "status": "customer_status", "type": "customer_type", "kyc": "kyc_status", "city": "city"},
        "transactions": {"date": "transaction_date", "id": "transaction_id", "account": "account_number", "type": "transaction_type", "status": "transaction_status", "amount": "amount"},
        "campaigns": {"date": "startdate", "name": "campaignname", "channel": "channel", "status": "status", "season": "seasonname", "budget": "budget"},
        "operations": {"date": "operation_date", "branch": "branch_name", "customers": "customers_served", "transactions": "transactions_processed", "staff": "staff_count"},
    }[workflow][filters["sort"]]
    present = [row for row in filtered if row.get(sort_key) is not None]
    missing = [row for row in filtered if row.get(sort_key) is None]
    present.sort(key=lambda row: row[sort_key], reverse=filters["direction"] == "desc")
    filtered = present + missing
    categories = {
        "service": ("feedback_status", "feedback_type"),
        "customers": ("customer_status", "customer_type"),
        "transactions": ("transaction_type", "transaction_status"),
        "campaigns": ("channel", "seasonname"),
        "operations": ("branch_name", "operation_date"),
    }
    def counts_for(category):
        counts = {}
        for row in filtered:
            label = (f"{row.get('branch_name') or 'Branch'} · ID {row.get('branch_id') if row.get('branch_id') is not None else 'Unknown'}"
                     if workflow == "operations" and category == "branch_name"
                     else str(row.get(category) if row.get(category) is not None else "Unknown"))
            counts[label] = counts.get(label, 0) + 1
        return [{"label": label, "value": value} for label, value in sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:8]]
    chart, secondary_chart = (counts_for(category) for category in categories[workflow])
    days = {}
    matrix = {}
    for row in filtered:
        raw_day = str(row.get(date_key) or "")[:10]
        try:
            day = date.fromisoformat(raw_day).isoformat()
        except ValueError:
            day = None
        if day:
            days[day] = days.get(day, 0) + 1
        category, secondary = categories[workflow]
        label = (f"{row.get('branch_name') or 'Branch'} · ID {row.get('branch_id') if row.get('branch_id') is not None else 'Unknown'}"
                 if workflow == "operations" and category == "branch_name"
                 else str(row.get(category) if row.get(category) is not None else "Unknown"))
        series = str(row.get(secondary) if row.get(secondary) is not None else "Unknown")
        matrix[(label, series)] = matrix.get((label, series), 0) + 1
    labels = {item["label"] for item in chart}
    series_labels = {item["label"] for item in secondary_chart}
    analytics = {
        "trend": [{"day": day, "value": days[day]} for day in sorted(days)[-14:]],
        "heatmap": [{"category": category, "series": series, "value": value} for (category, series), value in matrix.items() if category in labels and series in series_labels],
    }
    start = filters["page"] * PAGE_SIZE
    return {"source": "sample", "rows": filtered[start:start + PAGE_SIZE], "chart": chart, "secondary_chart": secondary_chart, "analytics": analytics, "analytics_errors": {}, "total": len(filtered), "page": filters["page"], "page_size": PAGE_SIZE}


def sample_details(workflow, record_id):
    from app import SAMPLE
    if workflow == "service":
        return {"customer": [{"customer_id": 1008, "first_name": "Avery", "last_name": "Patel", "customer_status": "Active", "customer_type": "Individual", "kyc_status": "Verified", "city": "Harbor Point"}] if record_id == 1008 else [],
                "calls": [call for call in SAMPLE["calls"] if call["customerid"] == record_id]}
    if workflow == "customers":
        return {"accounts": [{"account_id": 5001, "account_number": 73001, "account_type": "Savings", "account_status": "Active", "balance": 500, "currency_type": "USD", "branch_id": 12}] if record_id == 1008 else [],
                "transactions": SAMPLE_TRANSACTIONS if record_id == 1008 else [],
                "feedback": [row for row in SAMPLE["feedback"] if row["customer_id"] == record_id],
                "calls": [call for call in SAMPLE["calls"] if call["customerid"] == record_id]}
    if workflow == "campaigns":
        return {"enrollments": [{"customer_campaign_id": 501, "customer_id": 1008, "enrolled_at": "2026-11-15"}] if record_id == 21 else [], "performance": []}
    if workflow == "transactions":
        return {"accounts": [{"account_id": 5001, "account_number": 73001, "customer_id": 1008, "account_type": "Savings", "account_status": "Active", "balance": 500, "currency_type": "USD", "branch_id": 12}] if record_id == 73001 else []}
    return {"tasks": [{"task_id": 301, "task_name": "Review service requests", "status": "Open", "priority": "Medium", "due_date": "2026-11-20"}] if record_id == 12 else [], "transactions": [row for row in SAMPLE_TRANSACTIONS if row["branch_id"] == record_id]}
