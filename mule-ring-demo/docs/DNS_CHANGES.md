# Private DNS change record (coedemoga)

Records added by hand to the private Route53 zone of
`coedemoga.clouderapartners.click`. This describes one environment; for the
procedure on another, see
[Check private DNS for Kafka](AWC_SETUP.md#check-private-dns-for-kafka-before-deploying).

## Change

| Item | Value |
| --- | --- |
| Submitted | 2027-01-01 09:50:58 UTC, Route53 change `C10469902M9MOBZ5EGYZF`, `INSYNC` |
| Content | One batch of 41 `CREATE` actions: `A` aliases, each pointing at the same load balancer as its public record, `EvaluateTargetHealth=false` |
| Zone size | 77 records before, 118 after |
| Method | AWS CLI from an operator laptop, outside Terraform |
| Authorisation | Requested by the environment operator to copy the missing private records. **Retention of all 41 confirmed the same day** |
| Not changed | Existing records. `keycloak` differs between the public and private zones on purpose |

Why: pods resolve the environment domain through the private zone, so a name
that exists only in the public zone does not resolve inside the cluster. The
Flink jobs could not resolve Kafka.

## Inventory

All names end in `.coedemoga.clouderapartners.click`.

### Required by this pipeline (4)

- `coedemoga-csm-kafka.coedemoga-csm-cluster`
- `coedemoga-csm-kafka-0-broker.coedemoga-csm-cluster`
- `coedemoga-csm-kafka-1-broker.coedemoga-csm-cluster`
- `coedemoga-csm-kafka-2-broker.coedemoga-csm-cluster`

### Additional (37)

The Flink job configuration references none of these. Whether other in-cluster
services now depend on them has not been checked.

| Suffix | Names before the suffix | Count |
| --- | --- | --- |
| `.awc` | `registry` | 1 |
| `.coedemoga-caii2-cluster` | `diagnostics`, `knox` | 2 |
| `.coedemoga-caiw-cluster` | `coedemoga-caiw-caiw`; and `api`, `assets`, `consoles`, `grpc`, `grpcapi`, `livelog`, `livereload`, `models`, `rest`, `tcp-ingress`, `www`, each followed by `.coedemoga-caiw-caiw` | 12 |
| `.coedemoga-cas-cluster` | `api`, `llm-endpoints`, `mlflow`, `obs-api`, `registry`, `storage`, `studio`, `swagger` | 8 |
| `.coedemoga-caw-cluster` | `coedemoga-caw-ranger-kafka-5fb7dd1a`, and its `-0-broker`, `-1-broker`, `-2-broker` | 4 |
| `.coedemoga-cma-cluster` | `coedemoga-cma-cma-grpc` | 1 |
| `.coedemoga-maui-cluster` | `mlflow`, `storage`, `studio` | 3 |
| `.coedemoga-qbeast-clo-01-clust` | `coedemoga-qbeast-clo-01-inst-qbeast-ace-workspace`, `coedemoga-qbeast-clo-01-inst-qbeast-ace-workspace-mcp`, `diagnostics`, `knox` | 4 |
| `.coedemoga-qbeast-cluster` | `diagnostics`, `knox` | 2 |

## Terraform state and teardown

- The private zone is managed by Terraform; these 41 records are **not in its
  state**. A plan will not show them, and they have no external-dns ownership
  records.
- Route53 refuses to delete a zone that still has them. Delete these 41 before
  destroying the environment.
- The aliases name specific load balancers. If one is replaced, the public
  record may follow but these will not; update or recreate them.
- Automation that later creates private records must treat an identical existing
  record as done, and must not overwrite one that differs. Running a `CREATE`
  for an existing name fails the whole batch with `already exists`.
- Bringing them under Terraform needs an import, not a create.

## Removal

Not planned: the records are retained. At teardown, re-read the zone and delete
only names listed above whose alias still matches what is described here.
