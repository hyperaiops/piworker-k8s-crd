// Run inside the worker image; no external network or real model credentials needed.
import assert from "node:assert/strict";
import { execFile, execFileSync, spawn } from "node:child_process";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

async function* jsonLines(stream) {
  stream.setEncoding("utf8");
  let buffer = "";
  for await (const chunk of stream) {
    buffer += chunk;
    let end;
    while ((end = buffer.indexOf("\n")) !== -1) {
      const line = buffer.slice(0, end).replace(/\r$/, "");
      buffer = buffer.slice(end + 1);
      yield JSON.parse(line);
    }
  }
  assert.equal(buffer, "", "Pi exited with an incomplete JSONL record");
}

test("worker Pi model discovery, RPC and authenticated requests", { timeout: 60_000 }, async (t) => {
  assert.equal(process.getuid(), 10001, "run the smoke test as the image's non-root user");
  const extensionDir = "/opt/pi-extensions/litellm";
  const { dependencies } = JSON.parse(readFileSync(join(extensionDir, "package.json"), "utf8"));
  const version = execFileSync("pi", ["--version"], { encoding: "utf8", timeout: 10_000 }).trim();
  assert.equal(version, dependencies["@earendil-works/pi-coding-agent"]);
  for (const tool of ["bash", "git", "rg", "fdfind"]) {
    execFileSync(tool, ["--version"], { timeout: 5_000, stdio: "pipe" });
  }
  execFileSync(process.execPath, ["--input-type=module", "-e", `
    const api = await import("@earendil-works/pi-ai/api/openai-completions");
    if (typeof api.stream !== "function" || typeof api.streamSimple !== "function") {
      throw new Error("LiteLLM's lazy-loaded API module is incompatible");
    }
  `], { cwd: extensionDir, timeout: 10_000, stdio: "pipe" });
  console.log(`Pi ${version}; bash, git, rg and fdfind available; provider API imports successfully`);

  const home = mkdtempSync(join(tmpdir(), "pi-rpc-smoke-"));
  const agentDir = join(home, ".pi", "agent");
  mkdirSync(join(agentDir, "extensions"), { recursive: true });
  symlinkSync(extensionDir, join(agentDir, "extensions", "litellm"));
  const keyFile = join(home, "api-key");
  const key = "rpc-smoke-not-a-real-key";
  writeFileSync(keyFile, `${key}\n`, { mode: 0o600 });
  const model = "rpc-smoke-model";
  const requestErrors = [];
  let requestCount = 0;
  const mock = createServer(async (req, res) => {
    try {
      assert.equal(req.method, "POST");
      assert.equal(req.url, "/v1/chat/completions");
      assert.equal(req.headers.authorization, `Bearer ${key}`);
      let body = "";
      for await (const chunk of req) body += chunk;
      const payload = JSON.parse(body);
      assert.equal(payload.model, model);
      assert.equal(payload.stream, true);
      requestCount++;
      res.writeHead(200, { "content-type": "text/event-stream" });
      for (const choice of [
        { index: 0, delta: { role: "assistant", content: "rpc-smoke-ok" }, finish_reason: null },
        { index: 0, delta: {}, finish_reason: "stop" },
      ]) {
        res.write(`data: ${JSON.stringify({ id: "smoke", object: "chat.completion.chunk", created: 0, model, choices: [choice] })}\n\n`);
      }
      res.end("data: [DONE]\n\n");
    } catch (error) {
      requestErrors.push(error);
      res.writeHead(400, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: "mock request validation failed" } }));
    }
  });
  t.after(async () => {
    mock.closeAllConnections();
    await new Promise((resolve) => mock.close(resolve));
    rmSync(home, { recursive: true, force: true });
  });
  await new Promise((resolve, reject) => {
    mock.once("error", reject);
    mock.listen(0, "127.0.0.1", resolve);
  });
  const env = {
    ...process.env,
    HOME: home,
    PI_CODING_AGENT_DIR: agentDir,
    PI_LITELLM_BASE_URL: `http://127.0.0.1:${mock.address().port}/v1`,
    PI_LITELLM_MODEL: model,
    PI_LITELLM_API_KEY_FILE: keyFile,
  };

  await t.test("CLI discovers the configured model without provider/model flags", () => {
    const models = execFileSync("pi", ["--list-models", "litellm"], {
      cwd: "/workspace", env, encoding: "utf8", timeout: 10_000,
    });
    assert.match(models, /litellm/);
    assert.ok(models.includes(model), models);
  });

  for (const [name, selection] of [
    ["RPC using only the shared environment", []],
    ["RPC with explicit bridge flags", ["--provider", "litellm", "--model", model]],
  ]) {
    await t.test(name, { timeout: 20_000 }, async (st) => {
      const child = spawn("pi", ["--mode", "rpc", "--no-session", ...selection], {
        cwd: "/workspace", env, stdio: ["pipe", "pipe", "pipe"],
      });
      let stderr = "";
      let processError;
      child.stderr.setEncoding("utf8");
      child.stderr.on("data", (chunk) => { stderr = (stderr + chunk).slice(-64_000); });
      child.on("error", (error) => { processError = error; });
      child.stdin.on("error", (error) => { processError = error; });
      const closed = new Promise((resolve) => child.once("close", resolve));
      st.after(async () => {
        child.stdin.end();
        const timer = setTimeout(() => child.kill("SIGKILL"), 2_000);
        try {
          await closed;
        } finally {
          clearTimeout(timer);
        }
      });
      const records = jsonLines(child.stdout);
      let sequence = 0;
      async function request(type, fields = {}) {
        const id = `smoke-${++sequence}`;
        child.stdin.write(`${JSON.stringify({ id, type, ...fields })}\n`);
        while (true) {
          const { value: record, done } = await records.next();
          assert.ok(!done, `Pi exited before ${type}: ${processError || stderr}`);
          if (record.type !== "response") continue;
          assert.equal(record.id, id, `unexpected response: ${JSON.stringify(record)}`);
          assert.equal(record.command, type);
          assert.equal(record.success, true, `${type} failed: ${JSON.stringify(record)}\n${stderr}`);
          return record.data;
        }
      }
      const state = await request("get_state");
      assert.equal(state.model?.provider, "litellm", `wrong provider; stderr: ${stderr}`);
      assert.equal(state.model?.id, model);
      assert.equal(state.isStreaming, false);
      const available = await request("get_available_models");
      assert.ok(available.models.some((entry) => entry.provider === "litellm" && entry.id === model));
      const shell = await request("bash", { command: "git --version && rg --version && fdfind --version" });
      assert.equal(shell.exitCode, 0, shell.output);
      assert.match(shell.output, /git version/);
      assert.match(shell.output, /ripgrep/);
      assert.match(shell.output, /fdfind|fd \d/);
      assert.doesNotMatch(stderr, /not found\. Downloading|Failed to load extension|Error loading extension/i);
    });
  }

  await t.test("CLI sends the configured model and file-backed key without selection flags", async () => {
    const output = await new Promise((resolve, reject) => {
      const child = execFile("pi", ["--print", "--no-session", "Reply with rpc-smoke-ok."], {
        cwd: "/workspace", env, encoding: "utf8", timeout: 15_000,
      }, (error, stdout, stderr) => {
        if (error) reject(new Error(`Pi print failed: ${error.message}\n${stderr}\nstdout: ${stdout}\nrequests: ${requestCount}; mock errors: ${requestErrors.map((entry) => entry.message).join("; ")}`));
        else resolve(stdout);
      });
      child.stdin.end();
    });
    assert.deepEqual(requestErrors, []);
    assert.equal(requestCount, 1);
    assert.equal(output.trim(), "rpc-smoke-ok");
  });
});
