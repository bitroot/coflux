import { config, start } from "./server.ts";

const settings = config(process.env);
const { stop } = await start(settings);
console.log(`Server started. Running on port ${settings.port}.`);

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, () => {
    stop();
    process.exit(0);
  });
}
