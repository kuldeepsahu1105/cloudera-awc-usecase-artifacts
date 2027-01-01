import { ArrowRight } from "lucide-react";

export type HomeDestination = "overview" | "payments" | "cases" | "connections";

const flow = [
  ["Payments arrive", "Made-up bank payments are sent into Kafka (Streams Messaging)."],
  ["Patterns are flagged", "Flink (Streaming Analytics) watches each minute of payments."],
  ["Evidence is stored", "Payments and alerts are written to Iceberg tables, listed in Harmony Catalog and read with Trino."],
  ["Accounts are linked", "A graph shows who paid whom. PuppyGraph is planned; today a clearly labelled local stand-in draws it."],
  ["A case is drafted", "In Live mode an AI model writes a first draft from that evidence and states which route wrote it. Sample demo fills in a labelled template instead."],
  ["A person decides", "An investigator reads the draft and records the decision."],
];

const outcome = [
  ["The signal", "Which account, which rule, and the one-minute window that raised it."],
  ["The evidence", "The payments behind it, which you can download."],
  ["The linked accounts", "Who paid whom around that account, including loops."],
  ["A drafted brief", "What was seen, what is uncertain and what to check next."],
  ["A recorded decision", "Who approved it and why. In Live mode it is also written to the Lakehouse."],
];

const value = [
  ["Catch the pattern, not one payment", "Accounts that look normal payment by payment stand out together."],
  ["Investigate sooner", "Signals are raised while payments are still streaming, not in an overnight report."],
  ["Less manual assembly", "The investigator starts from a prepared file instead of collecting transactions by hand."],
  ["Explainable and auditable", "The rule, evidence, drafting model and human decision stay together."],
  ["One governed platform", "Streaming, storage, catalog and AI run on Cloudera AWC, so data is not copied around."],
];

const destinations: { id: HomeDestination; name: string; answers: string }[] = [
  {
    id: "overview",
    name: "Detection overview",
    answers: "Which accounts look suspicious, and who are they linked to?",
  },
  {
    id: "payments",
    name: "Payment events",
    answers: "Which individual payments are behind the numbers?",
  },
  {
    id: "cases",
    name: "Investigator cases",
    answers: "What does the drafted case say, and has a person approved it?",
  },
  {
    id: "connections",
    name: "AWC services",
    answers: "Which Cloudera services are really connected, and what is still needed?",
  },
];

const words = [
  ["Mule account", "An account used to receive and pass on someone else’s money."],
  ["Screening signal", "A pattern that met the rule and deserves a look."],
  ["Case file", "The draft summary plus the payments it is based on."],
  ["Synthetic data", "Made-up payments. No real customers."],
];

export function Home({
  onOpen,
  dataLabel,
  counts,
  tableSummary,
}: {
  onOpen: (tab: HomeDestination) => void;
  dataLabel: string;
  tableSummary: string;
  counts: { payments: number; signals: number; drafts: number; approved: number };
}) {
  return (
    <div className="home">
      <div className="home-main">
      <section className="panel">
        <h2>What this is about</h2>
        <p>
          Criminals move stolen money through “mule” accounts: ordinary-looking
          accounts that collect it and pass it on, sometimes in a circle. One
          payment looks normal. The pattern across many payments does not.
        </p>
        <p>
          This app spots that pattern, shows the linked accounts and prepares a
          case file, so an investigator starts from evidence instead of a pile
          of transactions. All payments are synthetic.
        </p>
        <p>
          A screening signal is raised when, within one minute, an account pays
          or is paid by at least 3 different accounts for a total of 10,000 or
          more. A signal is a reason to look, not proof of wrongdoing.
        </p>
      </section>
      <section className="panel">
        <h2>What you get at the end</h2>
        <p>
          One case file per flagged account, ready for an investigator to decide
          on:
        </p>
        <ul>
          {outcome.map(([part, detail]) => (
            <li key={part}>
              <strong>{part}.</strong> {detail}
            </li>
          ))}
        </ul>
      </section>
      <section className="panel">
        <h2>Why it matters to a bank</h2>
        <ul>
          {value.map(([point, detail]) => (
            <li key={point}>
              <strong>{point}.</strong> {detail}
            </li>
          ))}
        </ul>
        <p>
          This demo runs on synthetic data and has not measured savings or
          detection accuracy. A pilot would measure time from signal to
          decision, and how many signals investigators confirm.
        </p>
      </section>
      <section className="panel">
        <h2>How the data flows</h2>
        <ol>
          {flow.map(([step, detail]) => (
            <li key={step}>
              <strong>{step}.</strong> {detail}
            </li>
          ))}
        </ol>
      </section>
      <section className="panel">
        <h2>How to show it</h2>
        <ol>
          <li>
            Pick a data mode at the top. <strong>Live AWC</strong> uses the real
            services; <strong>Sample demo</strong> uses local examples and needs
            no connection.
          </li>
          <li>
            In Detection overview, press <strong>Generate batch</strong>, then{" "}
            <strong>Publish to AWC</strong> (or <strong>Add to sample</strong>{" "}
            in Sample demo).
          </li>
          <li>Choose a flagged account and look at its links.</li>
          <li>
            Press <strong>Draft selected case</strong>.
          </li>
          <li>Open Investigator cases, read the draft and record a decision.</li>
        </ol>
      </section>
      </div>
      <aside className="home-side">
      <section className="panel">
        <h2>Right now</h2>
        <p>{dataLabel}</p>
        <dl className="home-counts">
          <div>
            <dt>Payments</dt>
            <dd>{counts.payments.toLocaleString()}</dd>
          </div>
          <div>
            <dt>Signals</dt>
            <dd>{counts.signals}</dd>
          </div>
          <div>
            <dt>Cases to review</dt>
            <dd>{counts.drafts}</dd>
          </div>
          <div>
            <dt>Cases approved</dt>
            <dd>{counts.approved}</dd>
          </div>
        </dl>
        {tableSummary && <p>{tableSummary}. Each alert is shown once.</p>}
      </section>
      <section className="panel">
        <h2>Where to go</h2>
        <ul className="home-links">
          {destinations.map(({ id, name, answers }) => (
            <li key={id}>
              <button onClick={() => onOpen(id)}>
                <span>
                  <strong>{name}</strong>
                  <small>{answers}</small>
                </span>
                <ArrowRight size={16} aria-hidden="true" />
              </button>
            </li>
          ))}
        </ul>
      </section>
      <section className="panel">
        <h2>Words used here</h2>
        <dl className="home-words">
          {words.map(([word, meaning]) => (
            <div key={word}>
              <dt>{word}</dt>
              <dd>{meaning}</dd>
            </div>
          ))}
        </dl>
      </section>
      </aside>
    </div>
  );
}
