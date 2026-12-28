import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import test from "node:test";

import { unwrapObj } from "./rng.ts";
import {
  initGitRepo, resolveGoBin, sha256Hex, sleep, spawnProc, UdsRpcClient, waitUntil,
  withLiveDaemon as withSharedDaemon, withRoDb, type DstEnv,
} from "./uds_harness.ts";

const LEASE_TOKEN_RE = /^loopd_lease_[0-9a-f]+$/;
interface BoardMsg { seq: number; channel: string; sender: string; mentions: string[]; kind: string; artifacts: string[]; visibility: string; body: string; created_at_ms: number; }
interface RosterEntry { agent_id: string; state: string; parked_since_seq: number | null; last_read_seq: number; }
interface RunawaySignal { triggered: boolean; kind?: string; streak?: number; }
const withLiveDaemon = (suite: string, prefix: string, extraArgs: string[], fn: (env: DstEnv) => Promise<void>) => withSharedDaemon(suite, prefix, fn, extraArgs);

test("DST v0.4 #1: built-in --sweep-interval-ms 150 reclaims expired lease after real worker SIGKILL", async () => {
  await withLiveDaemon("v04_builtin_sweep_sigkill", "ldst-v4-swp-", ["--sweep-interval-ms", "150"], async ({ rng, sock, history, getDaemon, connect }) => {
    const admin = await connect(), sfx = rng.nextU32().toString(16), goalId = `g-swp-${sfx}`, taskId = `t-swp-${sfx}`;
    const health = await admin.callOk("system.health");
    assert.equal(Number(health.schema_version), 5);
    assert.equal(Number(health.sweep_interval_ms), 150);
    await admin.callOk("goal.create", { id: goalId, title: "Auto-sweep SIGKILL", status: "active" });
    await admin.callOk("task.add", { id: taskId, goal_id: goalId, title: "Orphaned", max_attempts: 3 });

    const workerCode = `const net=require("node:net"),[sock,g,t,o,ttl]=process.argv.slice(1),s=net.createConnection(sock),p=new Map();let b="",id=1;s.setEncoding("utf8");s.on("data",c=>{b+=c;for(let n=b.indexOf("\\n");n!==-1;n=b.indexOf("\\n")){const l=b.slice(0,n).trim();b=b.slice(n+1);if(!l)continue;const m=JSON.parse(l),f=p.get(m.id);if(f){p.delete(m.id);f(m);}}});const rpc=(m,x)=>new Promise(r=>{const k="w-"+(id++);p.set(k,r);s.write(JSON.stringify({id:k,method:m,params:x})+"\\n");});s.once("connect",async()=>{const l=await rpc("lease.acquire",{resource_key:"task:"+t,owner:o,ttl_ms:Number(ttl)}),tok=l.result.lease.fencing_token;await rpc("task.claim",{id:t,owner:o,fencing_token:tok});const tr=await rpc("turn.begin",{goal_id:g,task_id:t,agent_id:o});process.stdout.write(JSON.stringify({fencing_token:tok,turn_id:tr.result.turn.id})+"\\n");setInterval(()=>{},1000);});`;
    const worker = spawn(process.execPath, ["-e", workerCode, sock, goalId, taskId, "worker-doomed", "350"], { stdio: ["ignore", "pipe", "pipe"] });
    const workerExit = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) => worker.once("exit", (code, signal) => r({ code, signal })));
    try {
      const workerInfo = await new Promise<{ fencing_token: number; turn_id: string }>((resolve, reject) => {
        let out = "", err = ""; const tm = setTimeout(() => reject(new Error(`worker init timeout: ${err}`)), 5000);
        worker.stderr?.setEncoding("utf8"); worker.stderr?.on("data", (c: string) => { err += c; });
        worker.stdout?.setEncoding("utf8"); worker.stdout?.on("data", (c: string) => { out += c; const nl = out.indexOf("\n"); if (nl !== -1) { clearTimeout(tm); resolve(JSON.parse(out.slice(0, nl))); } });
      });
      assert.equal(unwrapObj(await admin.callOk("task.get", { id: taskId }), "task").status, "claimed");
      process.kill(worker.pid!, "SIGKILL");
      assert.equal((await workerExit).signal, "SIGKILL");
      history.push({ step: "worker_sigkilled", pid: worker.pid, workerInfo });

      await waitUntil(async () => { const t = unwrapObj(await admin.callOk("task.get", { id: taskId }), "task"); return t.status === "pending" && t.owner === null; }, "auto-reclaim", 4000);
      const t = unwrapObj(await admin.callOk("task.get", { id: taskId }), "task");
      assert.equal(t.status, "pending"); assert.equal(t.owner, null); assert.equal(t.lease_fencing_token, null); assert.equal(Number(t.attempt_count), 1);
      assert.equal(((await admin.callOk("turn.recover", { goal_id: goalId })).unsettled_turns as unknown[]).length, 0);
      const ledger = (await admin.callOk("turn.ledger", { goal_id: goalId })).events as Array<{ kind: string; turn_id: string | null }>;
      assert.ok(ledger.some((e) => e.kind === "turn.orphaned" && e.turn_id === workerInfo.turn_id) && ledger.some((e) => e.kind === "task.reclaimed"));
      const nextLease = unwrapObj(await admin.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "worker-rescue", ttl_ms: 5000 }), "lease");
      assert.equal(Number(nextLease.fencing_token), workerInfo.fencing_token + 1);

      const tShut = performance.now();
      await admin.callOk("system.shutdown");
      const dExit = await getDaemon().exitPromise;
      assert.equal(dExit.code, 0); assert.equal(dExit.signal, null);
      assert.ok(performance.now() - tShut < 1000);
    } finally {
      if (worker.exitCode === null && worker.signalCode === null) { try { process.kill(worker.pid!, "SIGKILL"); } catch {} await workerExit; }
    }
  });
});

test("DST v0.4 #2: role/tag routing + loop-runner --workers 3 private recovery refs & artifact://sha256 bundles", async () => {
  await withLiveDaemon("v04_role_routing_workers3", "ldst-v4-wrk-", ["--sweep-interval-ms", "0"], async ({ rng, tmpDir, sock, dbPath, history, connect }) => {
    const runnerBin = resolveGoBin(tmpDir, "loop-runner", path.join("cmd", "loop-runner")), admin = await connect();
    const sfx = rng.nextU32().toString(16), goalId = `g-wrk-${sfx}`, workRepo = path.join(tmpDir, "workrepo"), artifactDir = path.join(tmpDir, "artifacts");
    const baseSha = initGitRepo(workRepo, "README.txt", "baseline\n");

    await admin.callOk("goal.create", { id: goalId, title: "Multi-worker routing", status: "active" });
    const builderTaskIds = [`t-b1-${sfx}`, `t-b2-${sfx}`, `t-b3-${sfx}`], reviewerTaskId = `t-rev-${sfx}`;
    for (const id of builderTaskIds) await admin.callOk("task.add", { id, goal_id: goalId, title: `Build ${id}`, role: "builder", tags: ["backend", "v04"] });
    await admin.callOk("task.add", { id: reviewerTaskId, goal_id: goalId, title: "Review", role: "reviewer", tags: ["audit"] });

    assert.deepEqual(((await admin.callOk("task.list", { goal_id: goalId, ready_only: true, role: "builder", tag: "backend" })).tasks as Array<{ id: string }>).map((t) => t.id).sort(), [...builderTaskIds].sort());
    assert.deepEqual(((await admin.callOk("task.list", { goal_id: goalId, ready_only: true, role: "reviewer", tag: "audit" })).tasks as Array<{ id: string }>).map((t) => t.id), [reviewerTaskId]);
    await admin.callErr("task.claim", { id: reviewerTaskId, owner: "impostor", role: "builder" }, "CONFLICT");
    await admin.callErr("board.post", { goal_id: goalId, sender: "coord", body: "bad", artifacts: ["artifact://sha256/not64hex"] }, "INVALID_ARGUMENT");

    const proc = spawn(runnerBin, [
      "--socket", sock, "--goal", goalId, "--owner", "pool", "--workers", "3", "--role-filter", "builder", "--tag-filter", "backend",
      "--repo", workRepo, "--artifact-dir", artifactDir, "--board", "--channel", "main", "--watch-timeout-ms", "500",
      "--adapter", "cmd", "--cmd-template", `printf 'edit-%s\\n' "$LOOP_TASK_ID" > "work_\${LOOP_TASK_ID}.txt" && printf 'built %s\\n' "$LOOP_TASK_ID"`,
    ], { stdio: ["ignore", "pipe", "pipe"] });
    let stderr = ""; proc.stderr?.setEncoding("utf8"); proc.stderr?.on("data", (c: string) => { stderr += c; });
    const procExit = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) => proc.once("exit", (code, signal) => r({ code, signal })));
    try {
      await waitUntil(async () => {
        const tasks = (await admin.callOk("task.list", { goal_id: goalId })).tasks as Array<{ id: string; status: string }>;
        if (!builderTaskIds.every((id) => tasks.find((t) => t.id === id)?.status === "completed")) return false;
        return ((await admin.callOk("board.read", { goal_id: goalId, channel: "main", kinds: ["done"], limit: 50 })).messages as BoardMsg[]).filter((m) => m.sender.startsWith("pool")).length >= 3;
      }, `3 builders completed (${stderr.slice(-200)})`, 15_000);
      assert.equal(unwrapObj(await admin.callOk("task.get", { id: reviewerTaskId }), "task").status, "pending");
      proc.kill("SIGTERM"); await Promise.race([procExit, sleep(5000)]);
      assert.ok(proc.exitCode !== null || proc.signalCode !== null);
    } finally { if (proc.exitCode === null && proc.signalCode === null) { try { proc.kill("SIGKILL"); } catch {} await procExit; } }

    assert.equal(execFileSync("git", ["-C", workRepo, "for-each-ref", "--format=%(refname)", "refs/heads/loopd-work/"], { encoding: "utf8" }).trim(), "");
    const refMap = new Map(execFileSync("git", ["-C", workRepo, "for-each-ref", "--format=%(refname) %(objectname)", "refs/loopd/recovery/"], { encoding: "utf8" }).trim().split("\n").filter(Boolean).map((l) => l.split(" ") as [string, string]));
    assert.equal(refMap.size, 3);

    const ledgerEvs = (await admin.callOk("turn.ledger", { goal_id: goalId, kind: "task.completed", limit: 50 })).events as Array<{ payload?: { task_id?: string; result?: { subject_sha?: string; artifact_refs?: string[] } } }>;
    const doneMsgs = (await admin.callOk("board.read", { goal_id: goalId, channel: "main", kinds: ["done"], limit: 50 })).messages as BoardMsg[];
    for (const id of builderTaskIds) {
      const compEv = ledgerEvs.find((e) => e.payload?.task_id === id);
      const subjectSha = String(compEv?.payload?.result?.subject_sha ?? "");
      assert.match(subjectSha, /^[0-9a-f]{40,64}$/); assert.notEqual(subjectSha, baseSha);
      const turnRow = withRoDb(dbPath, (db) => db.prepare("SELECT id FROM turns WHERE task_id = ? ORDER BY rowid DESC LIMIT 1").get(id) as { id: string } | undefined);
      assert.ok(turnRow?.id);
      const expectedRef = `refs/loopd/recovery/${sha256Hex(Buffer.concat([Buffer.from(id, "utf8"), Buffer.from([0]), Buffer.from(turnRow.id, "utf8")]))}`;
      assert.equal(refMap.get(expectedRef), subjectSha, `recovery ref ${expectedRef} OID mismatch`);
      assert.equal(execFileSync("git", ["-C", workRepo, "show", `${subjectSha}:work_${id}.txt`], { encoding: "utf8" }).trim(), `edit-${id}`);
      const artRefs = compEv?.payload?.result?.artifact_refs ?? [];
      assert.equal(artRefs.length, 1);
      const digest = /^artifact:\/\/sha256\/([0-9a-f]{64})$/.exec(artRefs[0]!)![1]!;
      const mRaw = readFileSync(path.join(artifactDir, "sha256", digest, "manifest.json"));
      const dRaw = readFileSync(path.join(artifactDir, "sha256", digest, "diff.patch"));
      assert.equal(sha256Hex(mRaw), digest);
      const manifest = JSON.parse(mRaw.toString("utf8")) as Record<string, unknown>;
      assert.equal(manifest.candidate_sha, subjectSha); assert.equal(manifest.diff_sha256, sha256Hex(dRaw)); assert.equal(manifest.diff_bytes, dRaw.byteLength);
      assert.ok(dRaw.toString("utf8").includes(`edit-${id}`));
      assert.ok(doneMsgs.some((msg) => msg.body.includes(`task=${id}`) && msg.artifacts.includes(artRefs[0]!)), `missing board done artifact linkage for ${id}`);
    }
    history.push({ step: "bundles_checked", refs: refMap.size });
  });
});

test("DST v0.4 #3: anti-self-review SELF_REVIEW_FORBIDDEN + verify.list_results + stale expected_subject_sha GATE_FAILED", async () => {
  await withLiveDaemon("v04_verify_anti_self_review", "ldst-v4-ver-", ["--sweep-interval-ms", "0"], async ({ rng, history, connect }) => {
    const c = await connect(), sfx = rng.nextU32().toString(16), goalId = `g-ver-${sfx}`, taskId = `t-ver-${sfx}`;
    const autoGateId = `gate-auto-${sfx}`, humanGateId = `gate-human-${sfx}`, shaV1 = "a".repeat(40), shaV2 = "b".repeat(40), artUri = `artifact://sha256/${"1".repeat(64)}/manifest.json`;
    await c.callOk("goal.create", { id: goalId, title: "Anti-self-review", status: "active" });
    await c.callOk("task.add", { id: taskId, goal_id: goalId, title: "Builder change", role: "builder" });
    const tok = Number(unwrapObj(await c.callOk("lease.acquire", { resource_key: `task:${taskId}`, owner: "builder-alice", ttl_ms: 10_000 }), "lease").fencing_token);
    await c.callOk("task.claim", { id: taskId, owner: "builder-alice", fencing_token: tok, role: "builder" });
    const turn = unwrapObj(await c.callOk("turn.begin", { goal_id: goalId, task_id: taskId, agent_id: "builder-alice" }), "turn");
    await c.callOk("turn.settle", { turn_id: turn.id, effect_id: `eff-settle-${sfx}`, status: "completed", fencing_token: tok });
    await c.callOk("task.complete", { id: taskId, owner: "builder-alice", fencing_token: tok });
    await c.callOk("verify.register_gate", { id: autoGateId, goal_id: goalId, name: "ci", kind: "automated", task_id: taskId, required: true, require_independent_reviewer: true });
    await c.callOk("verify.register_gate", { id: humanGateId, goal_id: goalId, name: "human", kind: "human", task_id: taskId, required: true });

    assert.match((await c.callErr("verify.record_result", { gate_id: autoGateId, passed: true, subject_sha: shaV1 }, "GATE_FAILED")).message, /SELF_REVIEW_FORBIDDEN/);
    assert.match((await c.callErr("verify.record_result", { gate_id: autoGateId, passed: true, actor: "builder-alice", subject_sha: shaV1 }, "GATE_FAILED")).message, /SELF_REVIEW_FORBIDDEN/);
    assert.match((await c.callErr("verify.decide_human", { gate_id: humanGateId, decision: "approve", actor: "builder-alice", effect_id: `eff-self-h-${sfx}`, subject_sha: shaV1 }, "GATE_FAILED")).message, /SELF_REVIEW_FORBIDDEN/);
    await c.callErr("verify.record_result", { gate_id: autoGateId, passed: true, actor: "reviewer-bob", subject_sha: shaV1, artifact_refs: ["artifact://sha256/short"] }, "INVALID_ARGUMENT");

    await c.callOk("verify.record_result", { gate_id: autoGateId, passed: true, actor: "reviewer-bob", subject_sha: shaV1, artifact_refs: [artUri], evidence: { checks: "v1" } });
    await c.callOk("verify.decide_human", { gate_id: humanGateId, decision: "approve", actor: "reviewer-bob", effect_id: `eff-bob-h1-${sfx}`, subject_sha: shaV1, note: "LGTM" });
    assert.equal((await c.callOk("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV1, strict: true })).passed, true);
    const stale = await c.callOk("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV2, strict: false });
    assert.equal(stale.passed, false); assert.ok((stale.gates as Array<{ stale?: boolean }>).every((g) => g.stale === true));
    await c.callErr("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV2, strict: true }, "GATE_FAILED");

    await c.callOk("verify.record_result", { gate_id: autoGateId, passed: true, actor: "reviewer-bob", subject_sha: shaV2, artifact_refs: [artUri], evidence: { checks: "v2" } });
    await c.callOk("verify.decide_human", { gate_id: humanGateId, decision: "approve", actor: "reviewer-bob", effect_id: `eff-bob-h2-${sfx}`, subject_sha: shaV2, note: "LGTM2" });
    assert.equal((await c.callOk("verify.evaluate", { goal_id: goalId, expected_subject_sha: shaV2, strict: true })).passed, true);

    const hist = (await c.callOk("verify.list_results", { goal_id: goalId, gate_id: autoGateId })).results as Array<Record<string, unknown>>;
    history.push({ step: "list_results", n: hist.length });
    assert.equal(hist.length, 2); assert.equal(hist[0]!.subject_sha, shaV2); assert.equal(hist[1]!.subject_sha, shaV1);
    assert.equal(hist[0]!.actor, "reviewer-bob"); assert.deepEqual(hist[0]!.artifact_refs, [artUri]); assert.equal(hist[0]!.passed, true);
    assert.ok(Number(hist[0]!.created_at_ms) >= Number(hist[1]!.created_at_ms));
    assert.equal(((await c.callOk("verify.list_results", { goal_id: goalId, task_id: taskId, limit: 2 })).results as unknown[]).length, 2);
  });
});

test("DST v0.4 #4: board server-side visibility_filter='human' hides agent_only/quiet_for_people and never wakes human watchers", async () => {
  await withLiveDaemon("v04_board_visibility_human", "ldst-v4-vis-", ["--sweep-interval-ms", "0"], async ({ rng, history, connect }) => {
    const [admin, humanC, agentC] = await Promise.all([connect(), connect(), connect()]), goalId = `g-vis-${rng.nextU32().toString(16)}`;
    await admin.callOk("goal.create", { id: goalId, title: "Visibility", status: "active" });
    await admin.callOk("board.register", { goal_id: goalId, agent_id: "human-op", role: "human", channels: ["main"], mentions_only: false });
    await admin.callOk("board.register", { goal_id: goalId, agent_id: "agent-1", role: "worker", channels: ["main"], mentions_only: false });

    let humanWoke = false;
    const humanWatch = humanC.callOk("board.watch", { goal_id: goalId, agent_id: "human-op", channels: ["main"], after_seq: 0, mentions_only: false, visibility_filter: "human", timeout_ms: 15_000 }, 18_000).then((r) => { humanWoke = true; return r; });
    const agentWatch = agentC.callOk("board.watch", { goal_id: goalId, agent_id: "agent-1", channels: ["main"], after_seq: 0, mentions_only: false, visibility_filter: "all", timeout_ms: 15_000 }, 18_000);
    await waitUntil(async () => {
      const r = (await admin.callOk("board.snapshot", { goal_id: goalId, include_messages: false })).roster as RosterEntry[];
      return r.find((x) => x.agent_id === "human-op")?.state === "waiting" && r.find((x) => x.agent_id === "agent-1")?.state === "waiting";
    }, "watchers parked");

    const mAgent = unwrapObj(await admin.callOk("board.post", { goal_id: goalId, sender: "wx", channel: "main", mentions: ["@human-op", "@all"], visibility: "agent_only", body: "internal" }), "message");
    const agentRes = await agentWatch;
    assert.equal(agentRes.timed_out, false); assert.ok((agentRes.messages as BoardMsg[]).some((m) => m.seq === Number(mAgent.seq)));
    const mQuiet = unwrapObj(await admin.callOk("board.post", { goal_id: goalId, sender: "wx", channel: "main", mentions: ["@human-op", "@all"], visibility: "quiet_for_people", body: "hb" }), "message");
    await sleep(160); assert.equal(humanWoke, false);

    const tPub = performance.now();
    const mPub = unwrapObj(await admin.callOk("board.post", { goal_id: goalId, sender: "wx", channel: "main", mentions: ["@human-op"], visibility: "public", body: "review" }), "message");
    const humanRes = await humanWatch;
    history.push({ wakeMs: Number((performance.now() - tPub).toFixed(1)) });
    assert.equal(humanRes.timed_out, false); assert.ok(performance.now() - tPub < 500);
    assert.deepEqual((humanRes.messages as BoardMsg[]).map((m) => m.seq), [Number(mPub.seq)]);
    assert.deepEqual(((await admin.callOk("board.read", { goal_id: goalId, visibility_filter: "human" })).messages as BoardMsg[]).map((m) => m.seq), [Number(mPub.seq)]);
    assert.deepEqual(((await admin.callOk("board.read", { goal_id: goalId, visibility_filter: "all" })).messages as BoardMsg[]).map((m) => m.seq), [Number(mAgent.seq), Number(mQuiet.seq), Number(mPub.seq)]);
    assert.deepEqual(((await admin.callOk("board.snapshot", { goal_id: goalId, visibility_filter: "human", include_messages: true, since_seq: 0 })).unread_messages as BoardMsg[]).map((m) => m.seq), [Number(mPub.seq)]);
  });
});

test("DST v0.4 #5: auth.{status,lease,revoke} monotonic generation fencing + zero plaintext secret storage/echo", async () => {
  await withLiveDaemon("v04_auth_lease_fencing", "ldst-v4-aut-", ["--sweep-interval-ms", "0"], async ({ rng, tmpDir, sock, dbPath, history, connect }) => {
    const loopctl = resolveGoBin(tmpDir, "loopctl", path.join("cmd", "loopctl")), c = await connect(), principal = `svc-agent-${rng.nextU32().toString(16)}`;
    await c.callErr("auth.lease", { principal, ttl_ms: 3_600_001 }, "INVALID_ARGUMENT");
    await c.callErr("auth.lease", { principal, min_validity_ms: 300_001 }, "INVALID_ARGUMENT");
    const l1 = await c.callOk("auth.lease", { principal, scopes: ["repo:read", "verify:write"], ttl_ms: 120_000 });
    const tok1 = String(l1.lease_token ?? ""), gen1 = Number(l1.generation);
    assert.match(tok1, LEASE_TOKEN_RE); assert.ok(gen1 >= 1 && Number(l1.expires_at_ms) > Date.now()); assert.deepEqual(l1.scopes, ["repo:read", "verify:write"]);

    const st1 = await c.callOk("auth.status", { principal });
    assert.equal(st1.status, "active"); assert.equal(Number(st1.generation), gen1); assert.equal("lease_token" in st1, false); assert.ok(!JSON.stringify(st1).includes(tok1));
    withRoDb(dbPath, (db) => {
      const r = db.prepare("SELECT status, generation, lease_token_sha256 FROM auth_leases WHERE principal = ?").get(principal) as { status: string; generation: number; lease_token_sha256: string | null };
      assert.equal(r.status, "active"); assert.equal(r.generation, gen1); assert.equal(r.lease_token_sha256, sha256Hex(tok1));
      assert.equal((db.prepare("SELECT COUNT(*) AS n FROM ledger_events WHERE payload_json LIKE ?").get(`%${tok1}%`) as { n: number }).n, 0);
    });

    await c.callErr("auth.revoke", { principal, generation: gen1 + 7 }, "CONFLICT");
    const rev = await c.callOk("auth.revoke", { principal, generation: gen1 }), gen2 = Number(rev.generation);
    assert.equal(rev.revoked, true); assert.ok(gen2 > gen1);
    assert.equal((await c.callOk("auth.status", { principal })).status, "revoked");
    withRoDb(dbPath, (db) => assert.equal((db.prepare("SELECT lease_token_sha256 FROM auth_leases WHERE principal = ?").get(principal) as { lease_token_sha256: string | null }).lease_token_sha256, null));
    await c.callErr("auth.revoke", { principal, generation: gen1 }, "CONFLICT");
    const l2 = await c.callOk("auth.lease", { principal, scopes: ["repo:read"], ttl_ms: 60_000 });
    assert.match(String(l2.lease_token ?? ""), LEASE_TOKEN_RE); assert.notEqual(l2.lease_token, tok1); assert.ok(Number(l2.generation) >= gen2);

    const cliP = `cli-agent-${rng.nextU32().toString(16)}`;
    const ctlL = await spawnProc(loopctl, ["--socket", sock, "auth", "lease", "--principal", cliP, "--scopes", "repo:read", "--ttl-ms", "60000"]);
    assert.equal(ctlL.code, 0); const cliGen = Number(ctlL.json?.generation), cliTok = String(ctlL.json?.lease_token ?? ""); assert.match(cliTok, LEASE_TOKEN_RE);
    const ctlS = await spawnProc(loopctl, ["--socket", sock, "auth", "status", "--principal", cliP]);
    assert.equal(ctlS.code, 0); assert.equal(ctlS.json?.status, "active"); assert.ok(!ctlS.stdout.includes(cliTok));
    const ctlR = await spawnProc(loopctl, ["--socket", sock, "auth", "revoke", "--principal", cliP, "--generation", String(cliGen)]);
    assert.equal(ctlR.code, 0); assert.equal(ctlR.json?.revoked, true);
    history.push({ gen1, gen2, cliGen });
  });
});

test("DST v0.4 #6: 6-signal RunawayGuard (abab_action_cycle, exact_action_repeat, polling_repeat, etc.) trips circuit breaker", async () => {
  await withLiveDaemon("v04_runaway_guard_breaker", "ldst-v4-run-", ["--sweep-interval-ms", "0"], async ({ rng, history, connect }) => {
    const c = await connect(), sfx = rng.nextU32().toString(16), goalId = `g-run-${sfx}`;
    await c.callOk("goal.create", { id: goalId, title: "RunawayGuard", status: "active", max_no_progress_turns: 3, circuit_breaker_action: "waiting_human" });

    const drive = async (gid: string, probes: Array<Record<string, unknown>>, settleEff?: string) => {
      const tid = String(unwrapObj(await c.callOk("turn.begin", { goal_id: gid, agent_id: "bot" }), "turn").id);
      let sig: RunawaySignal = { triggered: false };
      for (const progress_probe of probes) {
        const ev = await c.callOk("turn.record_event", { turn_id: tid, kind: "step", progress_probe });
        sig = (ev.runaway_signal as RunawaySignal) ?? { triggered: false };
      }
      if (settleEff) assert.equal(unwrapObj(await c.callOk("turn.settle", { turn_id: tid, effect_id: settleEff, status: "completed" }), "turn").progress_made, false);
      return sig;
    };

    const s1 = await drive(goalId, ["edit_a", "edit_b", "edit_a", "edit_b"].map((action_key) => ({ action_key, state_changed: false })), `eff-r1-${sfx}`);
    assert.equal(s1.triggered, true); assert.equal(s1.kind, "abab_action_cycle");
    assert.equal(Number(unwrapObj(await c.callOk("goal.get", { id: goalId }), "goal").no_progress_streak), 1);

    const s2 = await drive(goalId, [0, 1, 2].map(() => ({ action_key: "run_lint_again", state_changed: false })), `eff-r2-${sfx}`);
    assert.equal(s2.triggered, true); assert.equal(s2.kind, "exact_action_repeat");
    assert.equal(Number(unwrapObj(await c.callOk("goal.get", { id: goalId }), "goal").no_progress_streak), 2);

    const t3 = String(unwrapObj(await c.callOk("turn.begin", { goal_id: goalId, agent_id: "bot" }), "turn").id);
    for (const [idx, cursor] of [[1, 10], [2, 20]] as const) {
      const adv = await c.callOk("turn.record_event", { turn_id: t3, kind: "poll", progress_probe: { action_key: `adv-${idx}`, polling: true, cursor, state_changed: true } });
      assert.equal((adv.runaway_signal as RunawaySignal | undefined)?.triggered ?? false, false);
    }
    let s3: RunawaySignal = { triggered: false };
    for (let i = 1; i <= 5 && !s3.triggered; i++) s3 = ((await c.callOk("turn.record_event", { turn_id: t3, kind: "poll", progress_probe: { action_key: `stag-${i}`, polling: true, cursor: 20, state_changed: false } })).runaway_signal as RunawaySignal) ?? { triggered: false };
    assert.equal(s3.triggered, true); assert.equal(s3.kind, "polling_repeat");
    assert.equal(unwrapObj(await c.callOk("turn.settle", { turn_id: t3, effect_id: `eff-r3-${sfx}`, status: "completed" }), "turn").progress_made, false);
    const tripped = unwrapObj(await c.callOk("goal.get", { id: goalId }), "goal");
    assert.equal(tripped.status, "waiting_human"); assert.equal(Number(tripped.no_progress_streak), 3);
    assert.ok(((await c.callOk("turn.ledger", { goal_id: goalId })).events as Array<{ kind: string }>).some((e) => e.kind === "circuit_breaker.tripped"));

    const g2 = `g-run2-${sfx}`; await c.callOk("goal.create", { id: g2, title: "Other 3 signals", status: "active" });
    const sigRes = await drive(g2, [1, 2, 3].map((i) => ({ action_key: `a-${i}`, result_key: "same", state_changed: false })));
    assert.equal(sigRes.triggered, true); assert.equal(sigRes.kind, "exact_result_repeat");
    const sigErr = await drive(g2, [1, 2, 3].map((i) => ({ action_key: `e-${i}`, result_key: `r-${i}`, error_family: "ECONNREFUSED", state_changed: false })));
    assert.equal(sigErr.triggered, true); assert.equal(sigErr.kind, "same_error_family");
    const sigUnch = await drive(g2, [1, 2, 3, 4].map((i) => ({ action_key: `u-${i}`, result_key: `ur-${i}`, state_changed: false, artifact_changed: false })));
    assert.equal(sigUnch.triggered, true); assert.equal(sigUnch.kind, "unchanged_progress_repeat");
    history.push({ step: "all_6_signals_verified" });
  });
});
