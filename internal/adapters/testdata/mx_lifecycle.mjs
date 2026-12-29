import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { PassThrough } from "node:stream";
import { setImmediate } from "node:timers/promises";
import { pathToFileURL } from "node:url";

const childProcess = createRequire(import.meta.url)("node:child_process");
const calls = [];
const streams = new Map();
childProcess.execFile = (_bin, args, _options, callback) => {
	calls.push(args);
	queueMicrotask(() => callback(null, "", ""));
};
childProcess.spawn = (_bin, args) => {
	const child = new EventEmitter();
	child.stdout = new PassThrough();
	child.exitCode = null;
	child.killed = false;
	child.kill = () => {
		child.killed = true;
		child.emit("close");
	};
	streams.set(args.at(-1), child);
	return child;
};
syncBuiltinESMExports();

const emitMessage = async (key, seq) => {
	streams.get(key).stdout.write(JSON.stringify({ seq, connection_id: "token", body: "Message " + seq }) + "\n");
	await setImmediate();
	assert(calls.some(args => args[1] === "inbox" && args.includes(String(seq)) && args.includes("--exact")));
};

const status = (key, agent, state, seq) => {
	const args = ["mx", "status", "--session-key", key, "--agent", agent, "--state", state, "--pid", String(process.pid)];
	if (seq !== undefined) args.push("--up-to-seq", String(seq));
	return args;
};

const [piPath, openCodePath] = process.argv.slice(2);
const { default: piExtension } = await import(pathToFileURL(piPath));
const piHooks = new Map();
const piCommands = new Map();
piExtension({
	on: (name, cb) => piHooks.set(name, cb),
	registerCommand: (name, value) => piCommands.set(name, value),
	sendUserMessage: (_text, options) => assert.equal(options.deliverAs, "followUp"),
});
const piContext = { sessionManager: { getSessionId: () => "one" } };
await piHooks.get("session_start")({}, piContext);
await piCommands.get("mx").handler("connect Build notes", piContext);
assert.deepEqual(calls.at(-1), ["mx", "connect", "--session-key", "pi:one", "--agent", "pi", "--pid", String(process.pid), "Build notes"]);
await emitMessage("pi:one", 10);
await piHooks.get("agent_start")();
assert.deepEqual(calls.at(-1), status("pi:one", "pi", "running"));
await emitMessage("pi:one", 11);
await piHooks.get("agent_end")();
assert.deepEqual(calls.at(-1), status("pi:one", "pi", "idle", 10));
await piHooks.get("agent_start")();
await piHooks.get("agent_end")();
assert.deepEqual(calls.at(-1), status("pi:one", "pi", "idle", 11));
await piHooks.get("session_shutdown")();
assert(streams.get("pi:one").killed);
assert.deepEqual(calls.at(-1), ["mx", "disconnect", "--session-key", "pi:one"]);

const { DeardevMXPlugin } = await import(pathToFileURL(openCodePath));
const plugin = await DeardevMXPlugin({
	client: { session: { promptAsync: request => assert.equal(request.path.id, "two") } },
});
const openEvent = (type, properties) => plugin.event({ event: { type, properties } });
await openEvent("session.created", { info: { id: "two" } });
await emitMessage("opencode:two", 21);
await openEvent("session.status", { sessionID: "two", status: { type: "busy" } });
assert.deepEqual(calls.at(-1), status("opencode:two", "opencode", "running"));
await emitMessage("opencode:two", 22);
await openEvent("session.status", { sessionID: "two", status: { type: "idle" } });
assert.deepEqual(calls.at(-1), status("opencode:two", "opencode", "idle", 21));
await openEvent("session.idle", { sessionID: "two" });
assert.deepEqual(calls.at(-1), status("opencode:two", "opencode", "idle", 0));
await openEvent("session.status", { sessionID: "two", status: { type: "busy" } });
await openEvent("session.idle", { sessionID: "two" });
assert.deepEqual(calls.at(-1), status("opencode:two", "opencode", "idle", 22));
await openEvent("session.deleted", { info: { id: "two" } });
assert(streams.get("opencode:two").killed);
assert.deepEqual(calls.at(-1), ["mx", "disconnect", "--session-key", "opencode:two"]);
await plugin.dispose();
