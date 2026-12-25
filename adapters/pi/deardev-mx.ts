/**
 * deardev Matrix bridge extension for Pi.
 *
 * Bridges standalone `deardev mx` Matrix threads into live Pi sessions via
 * `deardev mx watch` and delivers incoming developer replies using
 * `pi.sendUserMessage(..., { deliverAs: "followUp" })` with exact per-message ack.
 */

import { execFile, spawn, type ChildProcess } from "node:child_process";
import * as readline from "node:readline";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

const DEARDEV_BIN = process.env.DEARDEV_BIN || "deardev";
const CONNECT_RE = /\bdeardev\b[^\n]*\bmx\b[^\n]*\bconnect\b/;

interface WatchFrame {
	connection_id?: string;
	seq?: number;
	sender?: string;
	body?: string;
	error?: string;
}

function isManagedTask(): boolean {
	return Boolean(process.env.DEARDEV_TASK_ID || process.env.DEARDEV_TASK_TOKEN);
}

function formatMatrixMessage(frame: WatchFrame): string {
	const header = frame.sender ? `[Matrix from ${frame.sender}]` : "[Matrix]";
	return `${header}\n${frame.body ?? ""}`;
}

function runDeardev(args: string[]): Promise<{ ok: boolean; stdout: string; stderr: string }> {
	return new Promise((resolve) => {
		execFile(DEARDEV_BIN, args, { env: process.env }, (err, stdout, stderr) => {
			resolve({ ok: !err, stdout: stdout.trim(), stderr: stderr.trim() });
		});
	});
}

export default function deardevMXExtension(pi: ExtensionAPI) {
	if (isManagedTask()) {
		return;
	}

	let sessionKey = "";
	let watcher: ChildProcess | null = null;
	let generation = 0;
	let stopping = false;
	let deliveryChain = Promise.resolve();
	const pendingConnectCalls = new Set<string>();

	const stopWatcher = () => {
		generation += 1;
		if (!watcher) {
			return;
		}
		const child = watcher;
		watcher = null;
		try {
			child.kill("SIGTERM");
		} catch {
			// Ignore already exited child.
		}
	};

	const startWatcher = (key: string, restart = false) => {
		if (!key || stopping || isManagedTask()) {
			return;
		}
		if (restart) {
			stopWatcher();
		} else if (watcher && !watcher.killed && watcher.exitCode === null) {
			return;
		}
		const myGen = ++generation;
		const child = spawn(DEARDEV_BIN, ["mx", "watch", "--session-key", key], {
			env: process.env,
			stdio: ["ignore", "pipe", "pipe"],
		});
		watcher = child;

		const rl = readline.createInterface({ input: child.stdout });
		rl.on("line", (line) => {
			const trimmed = line.trim();
			if (!trimmed) {
				return;
			}
			let frame: WatchFrame;
			try {
				frame = JSON.parse(trimmed) as WatchFrame;
			} catch {
				return;
			}
			if (frame.error || !frame.body || !frame.seq) {
				return;
			}
			const seq = frame.seq;
			const connID = frame.connection_id ?? "";
			const text = formatMatrixMessage(frame);
			deliveryChain = deliveryChain.then(async () => {
				// Cancel stale queued deliveries after session switch, reconnect, or shutdown.
				if (stopping || myGen !== generation || isManagedTask()) {
					return;
				}
				try {
					pi.sendUserMessage(text, { deliverAs: "followUp" });
					const ackArgs = connID
						? ["mx", "inbox", "--connection", connID, "--ack", String(seq), "--exact"]
						: ["mx", "inbox", "--session-key", key, "--ack", String(seq), "--exact"];
					await runDeardev(ackArgs);
				} catch {
					// Leave only this exact message unacked so a subsequent reconnect can redeliver it.
				}
			});
		});

		const cleanup = () => {
			rl.close();
			if (watcher === child) {
				watcher = null;
			}
		};
		child.on("close", cleanup);
		child.on("error", cleanup);
	};

	const bindSession = (id: string, restart = false) => {
		if (!id) {
			return;
		}
		const nextKey = `pi:${id}`;
		const changed = sessionKey !== "" && sessionKey !== nextKey;
		if (changed) {
			stopWatcher();
		}
		sessionKey = nextKey;
		process.env.DEARDEV_SESSION_KEY = sessionKey;
		startWatcher(sessionKey, restart || changed);
	};

	pi.on("session_start", async (_event, ctx) => {
		stopping = false;
		const id = ctx.sessionManager?.getSessionId?.();
		if (id) {
			bindSession(id, false);
		}
	});

	pi.on("tool_call", async (event) => {
		if (event.toolName === "bash") {
			const cmd = (event.input as { command?: unknown } | undefined)?.command;
			if (typeof cmd === "string" && CONNECT_RE.test(cmd)) {
				pendingConnectCalls.add(event.toolCallId);
			}
		}
	});

	pi.on("tool_execution_end", async (event, ctx) => {
		if (!pendingConnectCalls.delete(event.toolCallId) || event.isError) {
			return;
		}
		const id = ctx.sessionManager?.getSessionId?.();
		if (id) {
			// Always restart on reconnect so the watcher binds to the newest connection.
			bindSession(id, true);
		} else if (sessionKey) {
			startWatcher(sessionKey, true);
		}
	});

	pi.on("session_shutdown", async () => {
		stopping = true;
		stopWatcher();
	});

	process.once("exit", () => {
		stopWatcher();
	});

	pi.registerCommand("mx", {
		description: "Manage standalone deardev Matrix connection (connect [note] | disconnect | status)",
		handler: async (args, ctx) => {
			const id = ctx.sessionManager?.getSessionId?.();
			if (id) {
				sessionKey = `pi:${id}`;
				process.env.DEARDEV_SESSION_KEY = sessionKey;
			}
			const trimmed = (args ?? "").trim();
			const [sub, ...rest] = trimmed.split(/\s+/).filter(Boolean);
			if (sub === "connect") {
				const cmdArgs = ["mx", "connect", "--session-key", sessionKey];
				if (rest.length > 0) {
					cmdArgs.push(rest.join(" "));
				}
				const res = await runDeardev(cmdArgs);
				if (!res.ok) {
					ctx.ui?.notify?.(`deardev mx connect failed: ${res.stderr || "unknown error"}`, "error");
					return;
				}
				stopping = false;
				startWatcher(sessionKey, true);
				ctx.ui?.notify?.(`Matrix connected (${sessionKey})`, "info");
				return;
			}
			if (sub === "disconnect") {
				stopWatcher();
				const res = await runDeardev(["mx", "disconnect", "--session-key", sessionKey]);
				if (!res.ok) {
					ctx.ui?.notify?.(`deardev mx disconnect failed: ${res.stderr || "unknown error"}`, "error");
					return;
				}
				ctx.ui?.notify?.("Matrix disconnected", "info");
				return;
			}
			const active = Boolean(watcher && !watcher.killed && watcher.exitCode === null);
			ctx.ui?.notify?.(
				active
					? `deardev mx watcher active (${sessionKey})`
					: `deardev mx watcher inactive (${sessionKey || "no session"})`,
				"info",
			);
		},
	});
}
