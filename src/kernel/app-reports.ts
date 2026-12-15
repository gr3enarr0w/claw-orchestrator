const apps = ['clawscan', 'clawpatch'] as const;
type AppId = (typeof apps)[number];
export type ReviewScope = Readonly<{
  runId: string;
  repositoryId: string;
  baseCommit: string;
  commit: string;
  gitTree: string;
  snapshotSha256: string;
  policySha256: string;
  operationId: string;
}>;
const scopeKeys = [
  'runId',
  'repositoryId',
  'baseCommit',
  'commit',
  'gitTree',
  'snapshotSha256',
  'policySha256',
  'operationId',
] as const;
const oid = /^[a-f0-9]{40}$/;
const sha256 = /^[a-f0-9]{64}$/;
const keyPart = /^[A-Za-z0-9._:-]{1,180}$/;
type Receipt = {
  version: 1;
  appId: AppId;
  scope: ReviewScope;
  appJobId: string;
  reportSha256: string;
  outcome: 'clean' | 'findings';
  evidenceRef: string;
};
type Entry = { actor: string; scope: ReviewScope; appId: AppId } & (
  { kind: 'intent' } | { kind: 'job'; appJobId: string } | { kind: 'receipt'; receipt: Receipt }
);
export interface ReportJournal {
  read(key: string): Promise<Entry | undefined>;
  /** Durable atomic CAS: never acknowledge a replacement before committing it. */
  replace(key: string, expected: Entry | undefined, next: Entry): Promise<boolean>;
}
type Request = (
  method: `${AppId}.workflowReport.${'start' | 'get'}`,
  params: Readonly<{ version: 1 } & ReviewScope>,
) => Promise<unknown>;
export interface ReportHost {
  journal: ReportJournal;
  /** Return a request transport bound to current, host-verified caller authority. */
  authorize(
    appId: AppId,
    action: 'start' | 'get',
    scope: ReviewScope,
  ): Promise<{ actor: string; request: Request } | undefined>;
}
const same = (value: unknown, scope: ReviewScope): boolean =>
  !!value &&
  typeof value === 'object' &&
  Object.keys(value).length === scopeKeys.length &&
  scopeKeys.every((k) => (value as Partial<ReviewScope>)[k] === scope[k]);
const valid = (v: unknown, re: RegExp): v is string => typeof v === 'string' && re.test(v);
const matchWireScope = (value: object, scope: ReviewScope): boolean =>
  scopeKeys.every((key) => Object.hasOwn(value, key) && (value as Partial<ReviewScope>)[key] === scope[key]);
function reply(v: unknown, appId: AppId, scope: ReviewScope, appJobId?: string) {
  if (!v || typeof v !== 'object') return;
  const r = v as Partial<Receipt> & { status?: string; complete?: boolean };
  return r.version === 1 &&
    r.appId === appId &&
    matchWireScope(r, scope) &&
    valid(r.appJobId, keyPart) &&
    (!appJobId || r.appJobId === appJobId)
    ? r
    : undefined;
}
async function tick(
  appId: AppId,
  scope: ReviewScope,
  host: ReportHost,
): Promise<Receipt | 'waiting' | 'held' | 'failed'> {
  const key = JSON.stringify([scope.runId, scope.operationId, appId]);
  const row = await host.journal.read(key);
  const grant = await host.authorize(appId, row ? 'get' : 'start', scope);
  if (
    !grant ||
    !valid(grant.actor, keyPart) ||
    (row && (row.actor !== grant.actor || row.appId !== appId || !same(row.scope, scope)))
  )
    return 'held';
  if (row?.kind === 'receipt') return row.receipt;
  if (row?.kind === 'intent') {
    let recovered;
    try {
      recovered = reply(await grant.request(`${appId}.workflowReport.get`, { version: 1, ...scope }), appId, scope);
    } catch {
      return 'held';
    }
    if (!recovered?.appJobId) return 'held';
    return (await host.journal.replace(key, row, { ...row, kind: 'job', appJobId: recovered.appJobId }))
      ? 'waiting'
      : 'held';
  }
  if (!row) {
    const intent = { kind: 'intent', actor: grant.actor, scope, appId } as const;
    if (!(await host.journal.replace(key, undefined, intent))) return 'waiting';
    let r;
    try {
      r = reply(await grant.request(`${appId}.workflowReport.start`, { version: 1, ...scope }), appId, scope);
    } catch {
      return 'held';
    }
    if (!r?.appJobId || !r.status) return 'held';
    return (await host.journal.replace(key, intent, { ...intent, kind: 'job', appJobId: r.appJobId }))
      ? 'waiting'
      : 'held';
  }
  let r;
  try {
    r = reply(await grant.request(`${appId}.workflowReport.get`, { version: 1, ...scope }), appId, scope, row.appJobId);
  } catch {
    return 'waiting';
  }
  if (!r) return 'held';
  if (r.status === 'queued' || r.status === 'running') return 'waiting';
  if (r.status === 'failed' || r.status === 'cancelled' || r.status === 'incomplete') return 'failed';
  if (
    r.status !== 'completed' ||
    r.complete === false ||
    !valid(r.reportSha256, sha256) ||
    !valid(r.evidenceRef, keyPart) ||
    (r.outcome !== 'clean' && r.outcome !== 'findings')
  )
    return 'held';
  const receipt: Receipt = {
    version: 1,
    appId,
    scope,
    appJobId: row.appJobId,
    reportSha256: r.reportSha256,
    outcome: r.outcome,
    evidenceRef: r.evidenceRef,
  };
  return (await host.journal.replace(key, row, { ...row, kind: 'receipt', receipt })) ? receipt : 'waiting';
}
type Result =
  { status: 'held' | 'waiting' | 'failed'; available?: Receipt[] } | { status: 'passed'; receipts: [Receipt, Receipt] };
/** One bounded advancement, called again by the authorized workflow host when needed. */
export async function advanceRequiredAppReports(input: ReviewScope, host: ReportHost): Promise<Result> {
  if (
    !same(input, input) ||
    !valid(input.runId, keyPart) ||
    !valid(input.operationId, keyPart) ||
    !valid(input.repositoryId, /^[a-z][a-z0-9-]+:[^\s:]{1,150}$/) ||
    ![input.baseCommit, input.commit, input.gitTree].every((x) => valid(x, oid)) ||
    ![input.snapshotSha256, input.policySha256].every((x) => valid(x, sha256))
  )
    return { status: 'held' };
  const scope = Object.freeze({ ...input });
  const [a, b] = await Promise.all(apps.map((app) => tick(app, scope, host)));
  const available = [a, b].filter((value): value is Receipt => typeof value === 'object');
  if (a === 'held' || b === 'held') return { status: 'held', available };
  if (a === 'waiting' || b === 'waiting') return { status: 'waiting', available };
  if (a === 'failed' || b === 'failed' || a.outcome === 'findings' || b.outcome === 'findings') {
    return { status: 'failed', available };
  }
  return { status: 'passed', receipts: [a, b] };
}

/** Host-only resolver: validate the approved finalized snapshot for this node visit. */
export interface VerifierAppReportPort {
  bind(
    target: Readonly<{ runId: string; nodeId: string; visit: number; cwd: string }>,
  ): Promise<{ scope: ReviewScope; host: ReportHost } | undefined>;
}
