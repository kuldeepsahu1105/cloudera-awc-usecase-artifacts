// The Flink SQL jobs deployed by scripts/flink-jobs.js and watched by the app.
export const flinkJobs = [
  {
    key: "detection",
    name: "axon_mule_detection",
    template: "flink-detection.sql",
  },
  {
    key: "payments",
    name: "axon_mule_payments_lakehouse",
    template: "flink-lakehouse.sql",
  },
  {
    key: "alerts",
    name: "axon_mule_alerts_lakehouse",
    template: "flink-alerts-lakehouse.sql",
  },
];
