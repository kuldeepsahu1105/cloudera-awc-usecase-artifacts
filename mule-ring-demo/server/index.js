import { configFromEnv } from "./config.js";
import { createStore } from "./store.js";
import { createServices } from "./services.js";
import { createApp } from "./app.js";

const config = configFromEnv();
const store = await createStore(config.dataDir);
const services = createServices(config, store);
const app = createApp({ config, store, services });
const server = app.listen(config.port, config.host, () => {
  console.log(`Axon workbench: http://${config.host}:${config.port}`);
  console.log(
    "Only PuppyGraph is a dummy. Missing AWC integrations remain explicitly unavailable.",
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
