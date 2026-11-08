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

// What a project id may be: one label of a hostname, as it's a subdomain under
// a public host, and safe as a file name, which is what a host may keep it as.
// Lowercase only, as hostnames aren't case-sensitive and filesystems may not be.
const PROJECT_ID = /^[a-z0-9](?:[a-z0-9_-]{0,61}[a-z0-9])?$/;

export const validProject = (id: string) => PROJECT_ID.test(id);

function baseDomain(publicHost: string | null): string | null {
  if (!publicHost?.startsWith("%.")) return null;
  return publicHost.slice(2).split(":")[0]!.toLowerCase();
}

export function resolveProject(
  config: RoutingConfig,
  host: string | undefined,
  header: string | undefined,
): Resolved {
  const hostname = (host ?? "").split(":")[0]!.toLowerCase();
  const base = baseDomain(config.publicHost);

  let fromHost: string | null = null;
  if (base === null) {
    fromHost = config.project;
  } else if (hostname.endsWith(`.${base}`)) {
    fromHost = hostname.slice(0, -base.length - 1);
  } else if (hostname !== base) {
    return { ok: false, status: 400, error: "invalid_host" };
  }

  if (fromHost && header && fromHost !== header) {
    return { ok: false, status: 403, error: "project_mismatch" };
  }
  const project = fromHost ?? header;
  if (!project) {
    return base === null && !config.project
      ? { ok: false, status: 500, error: "not_configured" }
      : { ok: false, status: 400, error: "project_required" };
  }
  if (config.project && project !== config.project) {
    return { ok: false, status: 403, error: "project_mismatch" };
  }
  if (!validProject(project)) return { ok: false, status: 400, error: "invalid_project" };
  return { ok: true, project };
}
