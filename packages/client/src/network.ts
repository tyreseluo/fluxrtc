export function checkedBase(raw: string, parent?: string) {
  const url = new URL(raw, parent);
  if (
    !["http:", "https:"].includes(url.protocol) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    (url.protocol === "http:" &&
      (parent?.startsWith("https:") ||
        globalThis.location?.protocol === "https:"))
  )
    throw new Error("Invalid or insecure endpoint");
  return url.href.replace(/\/+$/, "");
}
export class HttpError extends Error {
  constructor(readonly status: number) {
    super("HTTP " + status);
  }
}
async function request(url: string, init: RequestInit, ms: number) {
  const res = await fetch(url, {
    ...init,
    cache: "no-store",
    credentials: "omit",
    redirect: "error",
    signal: AbortSignal.timeout(ms),
  });
  if (!res.ok) throw new HttpError(res.status);
  return res;
}
export async function discoverRegions(base: string): Promise<string[]> {
  const entry = checkedBase(base);
  try {
    const { edges } = await (
      await request(entry + "/api/v1/regions", {}, 2500)
    ).json();
    const candidates = new Set<string>();
    for (const e of edges.slice(0, 32)) {
      if (typeof e?.api_base_url === "string")
        try {
          candidates.add(checkedBase(e.api_base_url, entry));
        } catch {}
    }
    const times = await Promise.all(
      [...candidates].map(async (url) => {
        const start = performance.now();
        try {
          await request(url + "/healthz", {}, 2500);
          return { url, ms: performance.now() - start };
        } catch {
          return null;
        }
      }),
    );
    return [
      ...new Set([
        ...times
          .filter((t) => t !== null)
          .sort((a, b) => a.ms - b.ms)
          .map((t) => t.url),
        entry,
      ]),
    ];
  } catch {
    return [entry];
  }
}
export async function resolveFastestRegion(entryBase: string) {
  return (await discoverRegions(entryBase))[0];
}
export function roomPath(room: string) {
  if (!room || room === "." || room === "..")
    throw new Error("Invalid room id");
  return "/api/v1/rooms/" + encodeURIComponent(room);
}
export async function rest<T>(
  bases: string[],
  path: string,
  body?: unknown,
  bearer?: string,
): Promise<{ base: string; value: T }> {
  const init: RequestInit =
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            ...(bearer ? { Authorization: "Bearer " + bearer } : {}),
          },
          body: JSON.stringify(body),
        };
  for (const base of bases) {
    let res;
    try {
      res = await request(checkedBase(base) + path, init, 10000);
    } catch (e) {
      if (base === bases.at(-1) || (e instanceof HttpError && e.status !== 404))
        throw e;
      continue;
    }
    return {
      base,
      value:
        res.status === 204 || res.status === 202 ? undefined : await res.json(),
    };
  }
  throw new Error("No reachable server");
}
