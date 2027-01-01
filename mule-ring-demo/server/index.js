import { configFromEnv } from "./config.js";
import { createStore } from "./store.js";
import { createServices } from "./services.js";
import { createApp } from "./app.js";
import { initializeSample, createSampleServices } from "./sample.js";
import path from "node:path";
import { loadPrivateEnv } from "./private-env.js";

await loadPrivateEnv();
const config = configFromEnv();
const store = await createStore(config.dataDir);
const services = createServices(config, store);
const sampleStore = config.allowSampleMode
  ? await createStore(path.join(config.dataDir, "sample"))
  : undefined;
if (sampleStore) await initializeSample(sampleStore);
const sampleServices = sampleStore
  ? createSampleServices(sampleStore)
  : undefined;
const app = createApp({ config, store, services, sampleStore, sampleServices });
const server = app.listen(config.port, config.host, () => {
  console.log(`Axon workbench: http://${config.host}:${config.port}`);
  console.log(
    "Live mode never falls back to sample data. Select Sample demo explicitly for the isolated local walkthrough.",
  );
});
void services.start();
const stop = () => {
  server.close(async () => {
    await services.stop();
    process.exit(0);
  });
  setTimeout(() => process.exit(1), 10000).unref();
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
