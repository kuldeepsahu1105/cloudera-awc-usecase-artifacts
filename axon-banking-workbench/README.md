# Banking Analytics

**Created by Partner SE Team - Kuldeep Sahu and CoE Team.**

A local web app, read-only by default, for exploring Project Axon banking data alongside Cloudera Data Visualization (CDV). It provides branch service, customer, transaction, campaign and branch operations workflows, with charts, search, filters, sortable and selectable tables, pagination and related-record details. It does not write to the source tables or change CDV filters.

Four [optional actions](docs/SETUP_AND_EXTENDING.md#optional-actions) — service notes, CDE job runs, Airflow triggers and DataFlow start/stop — are **off until configured**, require review and confirmation, and have not been run against a live AWC deployment.

The **AWC services** navigation item shows the banking architecture, setup steps, documentation, configured endpoint links and service checks. A successful authenticated Trino read is labeled **Verified** (customer table, `glue` catalog listing or data-file storage scheme); configured NiFi, Kafka, CDE, Airflow, AI Registry, AI Inference and Ranger connections can list their flows, topics, jobs, DAGs, models, endpoints and policy services; repository examples are shown separately and labeled as not live; optional endpoint checks show **Token accepted** (sign-in only) or **Reachable** (HTTP response only), not that a workload or integration succeeded. Sample mode never checks live services. See the [service checks and permissions guide](docs/SETUP_AND_EXTENDING.md#awc-service-status-and-authorization).

For a complete checkout-to-demo walkthrough, API reference, data onboarding and table/visual extension instructions, see the [Setup and integration guide](docs/SETUP_AND_EXTENDING.md). The [repository pipeline guide](../README.md) and [searchable user guide](../user-guide.html) describe the upstream AWC experiences and assets included in this checkout.

## Attribution and licensing

The app displays creator attribution in its header, expanded navigation and footer, and includes author metadata. Hover over the header credit to see the full team name; keyboard users can activate it with Enter or Space and dismiss it with Escape. On touch devices, tap **Credits**, then tap outside to dismiss it. Keep the creator credit visible in demos and documentation so the team's contribution remains identifiable.

Attribution is not copy protection and can be removed by someone who modifies the source. This repository's existing [Apache License 2.0](../LICENSE) is unchanged; it permits reuse subject to its terms. This branding does not establish exclusive ownership, add access controls or impose new licensing restrictions.

## 1. Prepare Project Axon on AWC

1. Follow the [Project Axon AWC setup guide](../README.md#5-step-by-step-setup) to deploy the pipeline, configure Glue and connect Cloudera Lakehouse Engine (Trino) to the `glue` catalog. The app expects the table names and columns in the [Glue setup SQL](../CLE/glue_catalog_database_setup.sql).
2. Ensure the pipeline has populated the tables and that the Trino identity has read access to them. Banking Analytics uses the following tables:

   | Workflow | Main table(s) | Related details |
   | --- | --- | --- |
   | Branch service | `core_banking_db.feedback`, `branch_management_db.branches` | `core_banking_db.customer`, `callcenter_data_s3.callcenter_interaction` |
   | Customers | `core_banking_db.customer` | `core_banking_db.account`, `core_banking_db.transaction`, `core_banking_db.feedback`, `callcenter_data_s3.callcenter_interaction` |
   | Transactions | `core_banking_db.transaction` | `core_banking_db.account`, `core_banking_db.customer` through the customer view |
   | Campaigns | `campaign_details.campaign_details`, `campaign_details.sales_seasonality` | `campaign_details.customer_campaign`, `campaign_details.campaign_performance` |
   | Branch operations | `branch_management_db.daily_operations`, `branch_management_db.branches` | `task_management_db.tasks`, `core_banking_db.transaction` |

   The customer branch filter also reads `core_banking_db.account`. All names above are under the `glue` catalog.
3. From the machine running the app, confirm network and HTTPS access to both the Lakehouse Engine endpoint and the AWC console. Obtain the Trino hostname, port and authorized user. Create an AWC access key and securely save its client ID and secret using the [AWC access-key instructions](https://docs.cloudera.com/cloudera-lakehouse-engine/2.0/bi-tools/topics/cle-create-awc-client.html). Signing in to the AWC browser console does not automatically authenticate this local app.

## 2. Install and run with live Trino data

From this directory, using Python 3:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Create a local configuration file and restrict its permissions:

```bash
cp .env.example .env
chmod 600 .env
```

Edit `.env` to set the Trino endpoint **hostname only**, port and user, AWC console HTTPS origin, access-key client ID and secret. Then start the app:

```bash
python app.py
```

The app automatically reads `.env` from its own directory, regardless of the current working directory. Existing environment variables take precedence, so all configuration can instead be supplied via the environment. `.env` is ignored by Git but contains plaintext credentials: protect it, never share it, and remove it when no longer needed. For example, to avoid saving the secret in a file, leave `AWC_CLIENT_SECRET` out of `.env` and enter it at a hidden prompt:

```bash
read -rs -p "AWC client secret: " AWC_CLIENT_SECRET; echo
export AWC_CLIENT_SECRET
python app.py
```

Open <http://127.0.0.1:8080>. Stop the server with Ctrl+C. To use a different local port, set `PORT` in `.env` or the environment before starting. TLS certificate verification is enabled; if the servers use private CAs, set `TRINO_CA_BUNDLE` and/or `AWC_CA_BUNDLE` to trusted CA bundle paths. Do not disable certificate validation.

Live Trino needs an AWC identity to authenticate the server's data requests; a console browser login does not authenticate this app. Ask your AWC administrator how to obtain an authorized access-key pair and configure it on the local server. By default the app exchanges the access key at `/api/v1/auth/access-keys/token` using the OAuth client-credentials grant, sending the key pair as HTTP Basic authentication. It keeps the short-lived token in memory and exchanges the key again before expiry. Access keys remain valid until revoked: protect them and revoke unused keys. The app does not request a browser access token.

Live Trino is the default (`AXON_DATA_SOURCE=trino`, or unset). In the app, select **Sample demo** to explicitly use illustrative data, or **Live Trino** to return to the configured connection. The source selection applies to the current page and its related-record requests; it does not change server configuration. The address bar records the open tab (`?tab=…`) and, if you chose a source other than the server default, that choice (`&source=…`), so refresh and browser Back/Forward return to the same place. Open the app without those parameters to start on the **Home** tab and default source. Home explains the use case and links to every tab; it queries no data. Search text, filters, pages and record IDs are not put in the URL and reset on reload. Connection, authentication and query errors are shown in the app and logged by the server; **there is no automatic sample-data fallback**.

### Alternative: supply a JWT directly

Explicitly select JWT mode instead of access-key exchange. Obtain a token using [Get an AWC access token](https://github.com/cloudera/End2EndLabs/blob/main/Project-Axon/AWC/README.md#get-an-awc-access-token), then set the same Trino host, port and user as above. Set `AXON_AUTH_MODE=jwt` and `TRINO_TOKEN` in `.env`, or supply them through the environment instead:

```bash
export AXON_AUTH_MODE=jwt
read -rs -p "AWC access token: " TRINO_TOKEN; echo
export TRINO_TOKEN
python app.py
```

In JWT mode, restart the server with a fresh token when it expires. Set `AXON_AUTH_MODE=access_key` (or remove it from both `.env` and the environment) to return to access-key exchange. The app does not fall back between authentication methods.

## 3. Optional sample mode

For an offline demonstration, select **Sample demo** in the app, or explicitly start in sample mode:

```bash
AXON_DATA_SOURCE=sample python app.py
```

Alternatively, set `AXON_DATA_SOURCE=sample` in `.env`. Sample mode needs the installed Python dependencies but no Trino connection. Its Branch service feedback includes illustrative, ticket-like customer service requests in different states; these are feedback examples, not tracked cases or a ticketing system. The UI labels its records as sample data; they are not the CDV dashboard's data. The in-app switch can still request live data when the server is configured in sample mode; it requires working Trino authentication and connectivity. Set `AXON_DATA_SOURCE=trino` (or remove it from both `.env` and the environment) to restore the default startup mode.

## Using Banking Analytics

Choose a workflow, enter search and applicable branch ID, status and date filters, then select **Apply filters**. **Clear** resets them. Sort via table headings; select a row to inspect its details and related records; use Previous and Next to page through results. Use the sidebar arrow to collapse or expand navigation. Filters change the displayed view only, not the underlying records. Refresh reloads from the selected source.

Two charts per workflow count all matching rows before pagination, displaying at most the eight most frequent categories: feedback status/type, customer status/type, transaction type/status, joined campaign-season rows by channel/season, and operation records by branch/date. Operation dates are ranked by frequency, not plotted as a time trend. Tables show 25 rows per page and allow up to 401 pages; related sections show at most 25 records each. Search is a case-insensitive substring match on workflow-specific fields; status is an exact case-insensitive match. Transaction search includes ID, account number, type, reference and description; branch and date filters use the transaction's own fields. Dates apply to the workflow's main record date and branch filtering applies only where offered. Customer branch filtering matches accounts at that branch. Selecting **Open customer** from feedback or an account filters by the exact customer ID; use **Clear** to return to all customers.

The donut, pie and stacked-share chart percentages are shares of the displayed categories only. When more than eight categories exist, omitted categories are not part of that percentage denominator; the matching-record count still reflects all matches.

The activity line shows counts for the latest 14 valid record dates with matches, before pagination. It does not infer zeroes for missing dates. The heatmap compares the categories displayed in the two distribution charts, so categories outside those top-eight lists are omitted. These are counts of workflow rows, not financial totals, and separate queries can observe changes at different times. If either additional visualization cannot be queried, it displays an error without replacing live data with sample data.

Returning to a previously visited menu reuses successful snapshots, including related records. When a snapshot is at least 30 minutes old, returning to its workflow or the browser tab triggers a refresh; the old view stays visible while it loads, and a failure is reported with the old timestamp. There is no background timer. The cache separates data sources, workflows, filters, sorting and pages and holds at most 40 requests, evicting the least recently used; it is discarded on page reload and never saved in browser storage. The **Last synced (app fetch)** notice shows the original fetch time, not an ingestion watermark. **Refresh data** immediately invalidates the current workflow's list and related-record results for the selected source and fetches again. Failed or partially unavailable responses are not retained.

Chart presentation controls switch between donut/pie/stacked share, horizontal bars/columns/lollipop, line/area/date columns and heatmap/count-table/bubble-matrix views without querying again. They display the same counts and retain textual values; changing a presentation does not change filters or data semantics. Date-column positions reflect elapsed time, not missing zeroes; bubble area represents count. The desktop header and collapsible navigation stay visible while you scroll, while mobile navigation remains compact.

The green **Connected · Live Trino** indicator follows a fresh successful live query. Reused results stay green and show **Trino connected · *time***, the time that query succeeded; it is not a new connectivity check (use **Refresh data** for one). Sample mode, loading and failure states are labeled separately.

## Data alignment and interpretation

- The CDV export includes feedback by type and customer counts by status; the workbench includes comparable categories but applies its own filters. Campaigns use the same campaign-to-season inner join as CDV's `season_dataset`. See the [CDV dashboard export](../CDV/visuals_1792760060935_glue.json).
- Feedback and daily operations join branch IDs to a branch lookup grouped by ID. Every underlying feedback or operation row is retained, including repeated fact IDs. If a branch ID has conflicting names, it is shown as **Multiple branch names** with its ID rather than choosing an arbitrary name. This avoids multiplying fact rows when the source has multiple branch records per ID, so counts can differ from CDV's raw joins.
- Campaign tables and charts count **joined campaign-season rows**, not distinct campaigns. Multiple matching season records may repeat a campaign. Season sales, revenue and retention describe the season, not the individual campaign; campaign performance records are shown separately.
- Customer transactions match the customer's accounts using `account_number`; an `EXISTS` lookup prevents duplicate account rows from multiplying transaction rows. Transaction details show accounts with the same account number and link to their associated customers. The source does not establish historical ownership or transfer counterparties, and shared/reused account numbers may link records to more than one customer. Branch transactions and tasks are associated by branch ID, not necessarily the date or specific selected operation. Calls, accounts, feedback and enrollments are contextual lookups, not CDV dashboard filters. A failed related section is shown as unavailable without hiding other sections.
- The app does not share CDV filters, permissions, refresh state or all its aggregations, so totals need not match a filtered CDV view. Project Axon's existing pipeline uses a dummy data generator: live mode queries the configured pipeline's actual records, which may themselves be generated data.

## Troubleshooting and safety

- **Authentication error:** verify the AWC console origin, access key, Trino user and permissions. In JWT mode, obtain a fresh token and restart. Never paste secrets or tokens into source files, commits, screenshots or chat.
- **Connection or TLS error:** check the host (without `https://`), port, network route, Lakehouse Engine readiness and trusted CA bundle.
- **Missing table or permission error:** check the `glue` catalog, the table setup and the identity's read permissions for every table used by the selected workflow.
- **Empty or unexpected results:** verify pipeline ingestion and dates, clear filters and check that the CDV and app use the same catalog and source data. Campaign joins can produce repeated rows.
- **Address already in use:** set `PORT` to a free local port and restart.

The server binds to localhost and has no authentication or authorization of its own (the operator key for [optional actions](docs/SETUP_AND_EXTENDING.md#optional-actions) is not a user login). Customer account numbers and transaction details are visible to anyone who can access the app. It is a demo, not a production deployment: do not expose it or use it for sensitive data without appropriate authentication, authorization, privacy and deployment controls. Avoid logging or sharing records and credentials.

Run focused tests from this directory with `python3 -m unittest -v test_app.py test_actions.py` and `node --test test_app.js`. Check JavaScript syntax with `node --check app.js && node --check actions.js`.
