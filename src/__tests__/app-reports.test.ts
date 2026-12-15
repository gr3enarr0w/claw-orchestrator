import { describe, expect, it } from 'vitest';
import {
  advanceRequiredAppReports,
  type ReviewScope,
  type ReportHost,
  type ReportJournal,
} from '../kernel/app-reports.js';

const scope: ReviewScope = {
  runId: 'wf-1',
  repositoryId: 'github:246',
  baseCommit: 'a'.repeat(40),
  commit: 'b'.repeat(40),
  gitTree: 'c'.repeat(40),
  snapshotSha256: 'd'.repeat(64),
  policySha256: 'e'.repeat(64),
  operationId: 'verify-1',
};
function fixture() {
  const state = new Map<string, Awaited<ReturnType<ReportJournal['read']>>>();
  const calls: string[] = [];
  let mode = 'ok';
  let actor: string | undefined = 'operator-1';
  const host: ReportHost & { request: NonNullable<Awaited<ReturnType<ReportHost['authorize']>>>['request'] } = {
    journal: {
      read: async (k) => state.get(k),
      replace: async (k, prior, next) => {
        if (state.get(k) !== prior) return false;
        state.set(k, next);
        return true;
      },
    },
    authorize: async () => (actor ? { actor, request: host.request } : undefined),
    request: async (method, { version, ...run }) => {
      expect(version).toBe(1);
      expect(run).toEqual(scope);
      calls.push(method);
      const appId = method.split('.')[0];
      if (mode === 'lost' && method.endsWith('.get')) return null;
      if (method.endsWith('.start')) {
        if (mode === 'lost') throw Error('ambiguous network error');
        return { version: 1, appId, ...run, appJobId: appId + '-job', status: 'queued' };
      }
      return {
        version: 1,
        appId,
        appJobId: appId + '-job',
        ...(mode === 'wrong-head' && appId === 'clawpatch' ? { ...run, commit: '0'.repeat(40) } : run),
        status: mode === 'failed' && appId === 'clawpatch' ? 'failed' : 'completed',
        complete: mode !== 'partial',
        outcome: mode === 'findings' && appId === 'clawpatch' ? 'findings' : 'clean',
        reportSha256: '0'.repeat(64),
        evidenceRef: 'owned-report',
      };
    },
  };
  return {
    host,
    calls,
    setMode: (m: string) => {
      mode = m;
    },
    setActor: (a: typeof actor) => {
      actor = a;
    },
  };
}
describe('app-owned report orchestration', () => {
  it('persists both app job IDs, then reconciles both reports without duplicate dispatch', async () => {
    const f = fixture();
    expect(await advanceRequiredAppReports(scope, f.host)).toMatchObject({ status: 'waiting' });
    const resumed = { ...f.host };
    const done = await advanceRequiredAppReports(scope, resumed);
    expect(done.status).toBe('passed');
    if (done.status === 'passed') expect(done.receipts.map((x) => x.appId)).toEqual(['clawscan', 'clawpatch']);
    expect(await advanceRequiredAppReports(scope, resumed)).toEqual(done);
    expect(f.calls.sort()).toEqual([
      'clawpatch.workflowReport.get',
      'clawpatch.workflowReport.start',
      'clawscan.workflowReport.get',
      'clawscan.workflowReport.start',
    ]);
  });
  it.each(['wrong-head', 'partial', 'failed'])('never passes a %s report', async (mode) => {
    const f = fixture();
    await advanceRequiredAppReports(scope, f.host);
    f.setMode(mode);
    expect((await advanceRequiredAppReports(scope, f.host)).status).not.toBe('passed');
  });
  it('holds uncertain dispatch across restart and refuses callers without matching authority', async () => {
    const f = fixture();
    f.setActor(undefined);
    expect((await advanceRequiredAppReports(scope, f.host)).status).toBe('held');
    expect(f.calls).toEqual([]);
    f.setActor('operator-1');
    f.setMode('lost');
    expect((await advanceRequiredAppReports(scope, f.host)).status).toBe('held');
    f.setActor('operator-2');
    expect((await advanceRequiredAppReports(scope, f.host)).status).toBe('held');
    f.setActor('operator-1');
    expect((await advanceRequiredAppReports(scope, f.host)).status).toBe('held');
    expect(f.calls.filter((method) => method.endsWith('.start'))).toHaveLength(2);
  });
});

import type { NodeContext } from '../kernel/engine.js';
import { executeVerifierNode } from '../kernel/nodes/verifier.js';
const node = { id: 'verify', kind: 'verifier', requireAppReports: true } as const;
const contextFor = (host?: ReportHost): NodeContext =>
  ({
    runId: scope.runId,
    cwd: '.',
    record: { nodes: { verify: { visits: 1 } } },
    signal: { aborted: false },
    ...(host ? { appReports: { bind: async () => ({ scope, host }) } } : {}),
  }) as unknown as NodeContext;
it('actual verifier hook fails closed when its host port is absent', async () => {
  expect((await executeVerifierNode(node, contextFor())).ok).toBe(false);
});
it.each(['ok', 'findings', 'wrong-head'])(
  'actual verifier exposes independently persisted app receipts: %s',
  async (mode) => {
    const f = fixture();
    f.setMode(mode);
    const first = await executeVerifierNode(node, contextFor(f.host));
    const second = await executeVerifierNode(node, contextFor({ ...f.host }));
    expect(f.calls.filter((x) => x.endsWith('.start'))).toHaveLength(2);
    expect(second.ok).toBe(mode === 'ok');
    expect(first.data).toEqual(second.data);
    const evidence = (
      second.data as { appReports: { status: string; available?: { appId: string; outcome: string }[] } }
    ).appReports;
    if (mode === 'findings') {
      expect(evidence.status).toBe('failed');
      expect(evidence.available).toContainEqual(expect.objectContaining({ appId: 'clawpatch', outcome: 'findings' }));
    }
    if (mode === 'wrong-head') {
      expect(evidence.status).toBe('held');
      expect(evidence.available?.map((r) => r.appId)).toEqual(['clawscan']);
    }
  },
);

it('reconciles a lost start reply by reading the exact saved scope without a second Start', async () => {
  const f = fixture();
  f.setMode('lost');
  const first = await executeVerifierNode(node, contextFor(f.host));
  expect(first.ok).toBe(false);
  f.setMode('ok');
  const resumed = await executeVerifierNode(node, contextFor({ ...f.host }));
  expect(resumed.ok).toBe(true);
  expect(f.calls.filter((method) => method.endsWith('.start'))).toHaveLength(2);
  expect(f.calls.filter((method) => method.endsWith('.get'))).toHaveLength(4);
});
