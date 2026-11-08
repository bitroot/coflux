import { config, start } from "./server.ts";

const settings = config(process.env);
const { stop } = await start(settings);

const { engine, routing } = settings;
const projects = routing.project
  ? `project "${routing.project}"`
  : `a project per subdomain of ${routing.publicHost!.slice(2)}`;
console.log(`Coflux ${engine.version} on port ${settings.port}, serving ${projects}.`);
console.log(`Data in ${settings.dataDir}.`);
if (!engine.requireAuth) {
  console.log("Authentication is off. Don't expose this server.");
} else if (!engine.superTokenHash && !engine.studioTeams) {
  // Nothing could get in: service tokens need a token to create them.
  console.warn(
    "Authentication is on, but no super token or Studio teams are set, so every request " +
      "will be refused. Set COFLUX_SUPER_TOKEN_HASH, or COFLUX_REQUIRE_AUTH=false for " +
      "local use.",
  );
}

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, () => {
    stop();
    process.exit(0);
  });
}
