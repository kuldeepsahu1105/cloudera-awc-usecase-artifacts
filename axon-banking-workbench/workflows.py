"""Read-only, parameterized queries for the workbench workflows."""

from datetime import date
import os
import auth

PAGE_SIZE = 25
WORKFLOWS = {
    "service": {
        "from": "glue.core_banking_db.feedback f LEFT JOIN glue.branch_management_db.branches b ON f.branch_id = b.branch_id",
        "select": "f.feedback_id, f.branch_id, b.branch_name, f.customer_id, f.feedback_type, f.feedback_rating, f.feedback_status, f.feedback_comment, f.feedback_date",
        "search": ["f.feedback_comment", "f.feedback_type", "b.branch_name", "f.customer_id", "f.feedback_id"],
        "status": "f.feedback_status", "date": "f.feedback_date", "branch": "f.branch_id",
        "category": "f.feedback_status", "id": "f.feedback_id",
        "sort": {"date": "f.feedback_date", "branch": "b.branch_name", "type": "f.feedback_type", "status": "f.feedback_status"},
    },
    "customers": {
        "from": "glue.core_banking_db.customer c",
        "select": "c.customer_id, c.first_name, c.last_name, c.customer_status, c.customer_type, c.kyc_status, c.city, c.created_at",
        "search": ["c.customer_id", "c.first_name", "c.last_name", "c.city"],
        "status": "c.customer_status", "date": "c.created_at", "branch_exists": "c.customer_id",
        "category": "c.customer_status", "id": "c.customer_id",
        "sort": {"date": "c.created_at", "name": "c.first_name", "status": "c.customer_status", "type": "c.customer_type"},
    },
    "campaigns": {
        "from": "glue.campaign_details.campaign_details c INNER JOIN glue.campaign_details.sales_seasonality s ON c.seasonid = s.seasonid",
        "select": "c.campaignid, c.campaignname, c.channel, c.status, c.startdate, c.enddate, c.budget, c.seasonid, s.seasonname, s.salesvolume, s.revenuegenerated, s.customerretentionrate",
        "search": ["c.campaignid", "c.campaignname", "c.channel", "s.seasonname"],
        "status": "c.status", "date": "c.startdate",
        "category": "c.channel", "id": "c.campaignid",
        "sort": {"date": "c.startdate", "name": "c.campaignname", "channel": "c.channel", "status": "c.status"},
    },
    "operations": {
        "from": "glue.branch_management_db.daily_operations o LEFT JOIN glue.branch_management_db.branches b ON o.branch_id = b.branch_id",
        "select": "o.operation_id, o.branch_id, b.branch_name, o.operation_date, o.customers_served, o.transactions_processed, o.staff_count, o.operational_cost",
        "search": ["o.operation_id", "o.branch_id", "b.branch_name"],
        "date": "o.operation_date", "branch": "o.branch_id",
        "category": "b.branch_name", "id": "o.operation_id",
        "sort": {"date": "o.operation_date", "branch": "b.branch_name", "customers": "o.customers_served", "transactions": "o.transactions_processed"},
    },
}

DETAILS = {
    "service": {
        "calls": ("SELECT interactionid, customerid, calltype, interactiondate, issueresolved, satisfactionrating FROM glue.callcenter_data_s3.callcenter_interaction WHERE customerid = ? ORDER BY interactiondate DESC LIMIT 25", "customer_id"),
    },
    "customers": {
        "accounts": ("SELECT account_id, account_type, account_status, balance, currency_type, branch_id FROM glue.core_banking_db.account WHERE customer_id = ? ORDER BY account_id LIMIT 25", "customer_id"),
        "feedback": ("SELECT feedback_id, branch_id, feedback_date, feedback_type, feedback_status, feedback_comment FROM glue.core_banking_db.feedback WHERE customer_id = ? ORDER BY feedback_date DESC LIMIT 25", "customer_id"),
        "calls": ("SELECT interactionid, customerid, calltype, interactiondate, issueresolved, satisfactionrating FROM glue.callcenter_data_s3.callcenter_interaction WHERE customerid = ? ORDER BY interactiondate DESC LIMIT 25", "customer_id"),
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
        clauses.append("(" + " OR ".join(f"strpos(lower(coalesce(cast({column} AS varchar), '')), lower(?)) > 0" for column in spec["search"]) + ")")
        values.extend([filters["q"]] * len(spec["search"]))
    if filters["status"]:
        clauses.append(f"lower(coalesce({spec['status']}, '')) = lower(?)")
        values.append(filters["status"])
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


def load_workflow(workflow, params):
    spec = WORKFLOWS[workflow]
    filters = parse_filters(workflow, params)
    if os.environ.get("AXON_DATA_SOURCE", "trino").lower() == "sample":
        return sample_workflow(workflow, filters)
    if os.environ.get("AXON_DATA_SOURCE", "trino").lower() != "trino":
        raise ValueError("AXON_DATA_SOURCE must be trino or sample")
    where, values = where_clause(spec, filters)
    conn = connection()
    try:
        cursor = conn.cursor()
        try:
            total = query(cursor, f"SELECT count(*) AS total FROM {spec['from']}{where}", values)[0]["total"]
            chart = query(cursor, f"SELECT coalesce(cast({spec['category']} AS varchar), 'Unknown') AS label, count(*) AS value FROM {spec['from']}{where} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 8", values)
            order = spec["sort"][filters["sort"]]
            direction = filters["direction"].upper()
            rows = query(cursor, f"SELECT {spec['select']} FROM {spec['from']}{where} ORDER BY {order} {direction} NULLS LAST, {spec['id']} OFFSET {filters['page'] * PAGE_SIZE} LIMIT {PAGE_SIZE}", values)
            return {"source": "trino", "rows": rows, "chart": chart, "total": total, "page": filters["page"], "page_size": PAGE_SIZE}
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
    if os.environ.get("AXON_DATA_SOURCE", "trino").lower() == "sample":
        return {"source": "sample", "sections": sample_details(workflow, record_id)}
    if os.environ.get("AXON_DATA_SOURCE", "trino").lower() != "trino":
        raise ValueError("AXON_DATA_SOURCE must be trino or sample")
    conn = connection()
    try:
        cursor = conn.cursor()
        try:
            return {"source": "trino", "sections": {name: query(cursor, sql, [record_id]) for name, (sql, _) in DETAILS[workflow].items()}}
        finally:
            cursor.close()
    finally:
        conn.close()


def sample_workflow(workflow, filters):
    from app import SAMPLE
    rows = {
        "service": SAMPLE["feedback"],
        "campaigns": SAMPLE["campaigns"],
        "customers": [{"customer_id": 1008, "first_name": "Avery", "last_name": "Patel", "customer_status": "Active", "customer_type": "Individual", "kyc_status": "Verified", "city": "Harbor Point", "created_at": "2026-10-01"}],
        "operations": [{"operation_id": "OP-41", "branch_id": 12, "branch_name": "Harbor Point", "operation_date": "2026-11-18", "customers_served": 45, "transactions_processed": 70, "staff_count": 8, "operational_cost": 1200}],
    }[workflow]
    fields = {
        "service": ("feedback_status", "feedback_date", "branch_id"),
        "customers": ("customer_status", "created_at", None),
        "campaigns": ("status", "startdate", None),
        "operations": (None, "operation_date", "branch_id"),
    }
    status_key, date_key, branch_key = fields[workflow]
    def matches(row):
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
        "service": {"date": "feedback_date", "branch": "branch_name", "type": "feedback_type", "status": "feedback_status"},
        "customers": {"date": "created_at", "name": "first_name", "status": "customer_status", "type": "customer_type"},
        "campaigns": {"date": "startdate", "name": "campaignname", "channel": "channel", "status": "status"},
        "operations": {"date": "operation_date", "branch": "branch_name", "customers": "customers_served", "transactions": "transactions_processed"},
    }[workflow][filters["sort"]]
    present = [row for row in filtered if row.get(sort_key) is not None]
    missing = [row for row in filtered if row.get(sort_key) is None]
    present.sort(key=lambda row: row[sort_key], reverse=filters["direction"] == "desc")
    filtered = present + missing
    category = {"service": "feedback_status", "customers": "customer_status", "campaigns": "channel", "operations": "branch_name"}[workflow]
    counts = {}
    for row in filtered:
        label = row.get(category) or "Unknown"
        counts[label] = counts.get(label, 0) + 1
    chart = [{"label": label, "value": value} for label, value in sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:8]]
    start = filters["page"] * PAGE_SIZE
    return {"source": "sample", "rows": filtered[start:start + PAGE_SIZE], "chart": chart, "total": len(filtered), "page": filters["page"], "page_size": PAGE_SIZE}


def sample_details(workflow, record_id):
    from app import SAMPLE
    if workflow == "service":
        return {"calls": [call for call in SAMPLE["calls"] if call["customerid"] == record_id]}
    if workflow == "customers":
        return {"accounts": [{"account_id": 5001, "account_type": "Savings", "account_status": "Active", "balance": 500, "currency_type": "USD", "branch_id": 12}] if record_id == 1008 else [],
                "feedback": [row for row in SAMPLE["feedback"] if row["customer_id"] == record_id],
                "calls": [call for call in SAMPLE["calls"] if call["customerid"] == record_id]}
    if workflow == "campaigns":
        return {"enrollments": [{"customer_campaign_id": 501, "customer_id": 1008, "enrolled_at": "2026-11-15"}] if record_id == 21 else [], "performance": []}
    return {"tasks": [{"task_id": 301, "task_name": "Review service requests", "status": "Open", "priority": "Medium", "due_date": "2026-11-20"}] if record_id == 12 else [], "transactions": []}
