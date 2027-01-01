# Outcome and business value

## The problem

Fraud proceeds move through "mule" accounts that receive money and pass it on,
sometimes in a loop. Each payment can look normal. The risk shows only across
many payments and accounts, and assembling that picture by hand is slow.

## The end outcome

The use case ends with **an investigation case file that a person has decided
on**, not with an alert or a chart.

| Part of the case file | Question it answers |
|---|---|
| Alert: account, rule, severity, one-minute window | Why is this account being looked at? |
| Payments and the Iceberg snapshot they were read from | What is the evidence, and can it be reproduced? |
| Linked accounts and payment loops | Who else is involved? |
| Table owner, classification and lineage | Can this data be trusted and used? |
| Drafted brief with limitations and suggested checks | What was seen, what is uncertain, what next? |
| Reviewer, note and time of approval | Who decided, and on what basis? |

In the app: open **Investigator cases**, choose a case, read the draft, record
the approval and download the case and evidence as JSON. In Live mode the
approval is also written to the `case_decisions` Iceberg table. The app records
approval only; it has no reject or close action, and it never blocks an account
or files a report.

## Business value

| Value | How this use case delivers it | What a pilot should measure |
|---|---|---|
| Catch coordinated behaviour | Fan-in and fan-out rules over many accounts, plus graph links | Share of signals investigators confirm; known cases missed |
| React sooner | Rules run on the payment stream instead of an overnight batch | Time from payment to signal |
| Less manual assembly | Evidence, links and a first draft arrive together | Investigator time per case |
| Consistent, explainable decisions | Same case structure; rule, evidence, model and human decision kept together | Audit findings; rework |
| Governed data, no extra copies | Streaming, Iceberg, catalog, query and AI services on Cloudera AWC | Number of separate tools and data copies |

Who uses it: financial-crime investigators (decide), their managers (queue and
workload), and risk or audit teams (evidence and lineage).

## What is not proven

All payments are synthetic. No savings, accuracy, false-positive rate or
regulatory fitness has been measured. The two rules are deliberately simple and
would need tuning on real data. PuppyGraph is represented by a labelled local
stand-in until it is deployed.

## Say it in 30 seconds

> Payments stream in, and accounts that suddenly collect from or scatter to many
> others are flagged. The app shows who is linked and drafts the case file, so
> the investigator reviews evidence instead of assembling it. A person still
> makes every decision.
