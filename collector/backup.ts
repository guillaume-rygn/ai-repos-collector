// Backup of the site's database, outside Cloudflare.
//   node collector/backup.ts dump <dir>             download every table as text files (small, stable diffs for git)
//   node collector/backup.ts verify <dir>           rebuild a SQLite database from the files and check it
//   node collector/backup.ts restore <dir> <file>   same, kept as <file> (.sqlite), or <file>.sql to load into a new D1
// Env (dump): WORKER_URL, ADMIN_TOKEN. The star history cannot be collected again: GitHub does not give it.

import { createWriteStream, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";

type Table = { name: string; key: string[]; rows: number };
type Manifest = { made_at: string; tables: (Table & { cols: string[] })[] };

/** File of a row: history is cut by month, so past months never change; repos by id, to keep files small. */
const part = (table: string, row: Record<string, any>): string =>
  table === "snapshots" || table === "gh_trending" ? row.day.slice(0, 7)
  : table === "rankings" ? `${row.period}-${row.day.slice(0, 7)}`
  : table === "repos" ? String(row.id % 10)
  : "all";

async function get(path: string): Promise<any> {
  for (let i = 1; ; i++) {
    try {
      const res = await fetch(process.env.WORKER_URL!.replace(/\/$/, "") + path, { headers: { authorization: `Bearer ${process.env.ADMIN_TOKEN}` }, signal: AbortSignal.timeout(60_000) });
      if (!res.ok) throw new Error(`${path.split("&")[0]} → ${res.status}`);
      return await res.json();
    } catch (e) {
      if (i === 5) throw e;
      await new Promise((r) => setTimeout(r, i * 3000));
    }
  }
}

async function dump(dir: string) {
  const old: Manifest | null = existsSync(join(dir, "manifest.json")) ? JSON.parse(readFileSync(join(dir, "manifest.json"), "utf8")) : null;
  const { sql, tables } = (await get("/admin/export")) as { sql: string[]; tables: Table[] };
  // A table that lost rows since the last backup is an accident until proven otherwise: keep the good copy.
  for (const t of tables) {
    const before = old?.tables.find((o) => o.name === t.name)?.rows ?? 0;
    if (t.rows < before * 0.95 && !process.env.ALLOW_SHRINK) throw new Error(`${t.name} went from ${before} to ${t.rows} rows: backup refused (ALLOW_SHRINK=1 to accept)`);
  }
  const manifest: Manifest = { made_at: new Date().toISOString(), tables: [] };
  const read = async (t: Table) => {
    const files = new Map<string, string[]>();
    let cols: string[] = [];
    let rows = 0;
    let after: unknown[] | null = null;
    do {
      const page: { cols: string[]; rows: unknown[][]; next: unknown[] | null } = await get(`/admin/export?table=${t.name}${after ? `&after=${encodeURIComponent(JSON.stringify(after))}` : ""}`);
      if (page.rows.length) cols = page.cols;
      for (const r of page.rows) {
        const p = part(t.name, Object.fromEntries(page.cols.map((c, i) => [c, r[i]])));
        if (!files.has(p)) files.set(p, []);
        files.get(p)!.push(JSON.stringify(r));
      }
      rows += page.rows.length;
      after = page.next;
    } while (after);
    // The site keeps writing while we read: a few rows more are fine, missing ones are not.
    if (rows < t.rows * 0.999) throw new Error(`${t.name}: read ${rows} rows of ${t.rows}`);
    const out = join(dir, "data", t.name);
    rmSync(out, { recursive: true, force: true });
    mkdirSync(out, { recursive: true });
    for (const [p, lines] of files) writeFileSync(join(out, `${p}.jsonl`), lines.join("\n") + "\n");
    return { ...t, rows, cols };
  };
  mkdirSync(dir, { recursive: true });
  // The two big tables side by side with the small ones.
  const big = tables.filter((t) => t.rows > 5e5), small = tables.filter((t) => t.rows <= 5e5);
  const done = new Map<string, Awaited<ReturnType<typeof read>>>();
  await Promise.all([...big.map((t) => [t]), small].map(async (list) => { for (const t of list) done.set(t.name, await read(t)); }));
  manifest.tables = tables.map((t) => done.get(t.name)!);
  writeFileSync(join(dir, "schema.sql"), sql.join("\n") + "\n");
  writeFileSync(join(dir, "manifest.json"), JSON.stringify(manifest, null, 1) + "\n");
  console.log(`backup: ${manifest.tables.map((t) => `${t.name} ${t.rows}`).join(", ")}`);
}

function* rowsOf(dir: string, table: string): Generator<unknown[]> {
  const from = join(dir, "data", table);
  if (!existsSync(from)) return;
  for (const f of readdirSync(from).sort()) for (const line of readFileSync(join(from, f), "utf8").split("\n")) if (line) yield JSON.parse(line);
}

function restore(dir: string, file: string) {
  const manifest = JSON.parse(readFileSync(join(dir, "manifest.json"), "utf8")) as Manifest;
  const schema = readFileSync(join(dir, "schema.sql"), "utf8");
  if (existsSync(file)) throw new Error(`${file} already exists`);
  const db = new DatabaseSync(file);
  db.exec(schema);
  for (const t of manifest.tables) {
    if (!t.rows) continue;
    const insert = db.prepare(`INSERT INTO ${t.name} (${t.cols.join(", ")}) VALUES (${t.cols.map(() => "?").join(", ")})`);
    db.exec("BEGIN");
    for (const r of rowsOf(dir, t.name)) insert.run(...(r as any[]));
    db.exec("COMMIT");
    const n = (db.prepare(`SELECT COUNT(*) AS n FROM ${t.name}`).get() as { n: number }).n;
    if (n !== t.rows) throw new Error(`${t.name}: ${n} rows restored, ${t.rows} expected`);
  }
  const ok = (db.prepare("PRAGMA integrity_check").get() as { integrity_check: string }).integrity_check;
  if (ok !== "ok") throw new Error(`integrity: ${ok}`);
  const { last, days } = db.prepare("SELECT MAX(day) AS last, COUNT(DISTINCT day) AS days FROM snapshots").get() as { last: string; days: number };
  db.close();
  console.log(`restored: ${manifest.tables.reduce((n, t) => n + t.rows, 0)} rows, ${days} days of history up to ${last}`);
}

/** Statements for a new D1 (the tables come from the site's migrations), 200 rows each. */
function toSql(dir: string, file: string) {
  const manifest = JSON.parse(readFileSync(join(dir, "manifest.json"), "utf8")) as Manifest;
  const out = createWriteStream(file);
  const lit = (v: unknown) => (v === null ? "NULL" : typeof v === "number" ? String(v) : `'${String(v).replace(/'/g, "''")}'`);
  for (const t of manifest.tables) {
    let values: string[] = [];
    let size = 0;
    const flush = () => { if (values.length) out.write(`INSERT OR REPLACE INTO ${t.name} (${t.cols.join(", ")}) VALUES\n${values.join(",\n")};\n`); values = []; size = 0; };
    for (const r of rowsOf(dir, t.name)) {
      const v = `(${r.map(lit).join(",")})`;
      if (values.length === 200 || size + v.length > 80_000) flush(); // D1 takes statements up to 100 KB
      values.push(v);
      size += v.length;
    }
    flush();
  }
  out.end();
}

const [command, dir, file] = process.argv.slice(2);
if (command === "dump" && dir) await dump(dir);
else if (command === "verify" && dir) restore(dir, ":memory:");
else if (command === "restore" && dir && file) file.endsWith(".sql") ? toSql(dir, file) : restore(dir, file);
else {
  console.error("usage: backup.ts dump|verify <dir>, restore <dir> <file.sqlite|file.sql>");
  process.exit(1);
}
