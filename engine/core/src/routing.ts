// Which project a request is for. Pure, because a host needs it before there's
// an engine to ask.

export interface RoutingConfig {
  // COFLUX_PROJECT: restricts the server to one project.
  project: string | null;
  // COFLUX_PUBLIC_HOST, with `%` standing for the project.
  publicHost: string | null;
}

export type Resolved =
  | { ok: true; project: string }
  | { ok: false; status: number; error: string };

function baseDomain(publicHost: string | null): string | null {
  if (!publicHost?.startsWith("%.")) return null;
  return publicHost.slice(2).split(":")[0]!;
}

export function resolveProject(
  config: RoutingConfig,
  host: string | undefined,
  header: string | undefined,
): Resolved {
  const hostname = (host ?? "").split(":")[0]!;
  const base = baseDomain(config.publicHost);

  let fromHost: string | null = null;
  if (base === null) {
    fromHost = config.project;
  } else if (hostname.endsWith(`.${base}`)) {
    fromHost = hostname.slice(0, -base.length - 1);
    if (config.project && fromHost !== config.project) {
      return { ok: false, status: 403, error: "project_mismatch" };
    }
  } else if (hostname !== base) {
    return { ok: false, status: 400, error: "invalid_host" };
  }

  if (fromHost && header && fromHost !== header) {
    return { ok: false, status: 403, error: "project_mismatch" };
  }
  const project = fromHost ?? header;
  if (project) return { ok: true, project };
  return base === null && !config.project
    ? { ok: false, status: 500, error: "not_configured" }
    : { ok: false, status: 400, error: "project_required" };
}
