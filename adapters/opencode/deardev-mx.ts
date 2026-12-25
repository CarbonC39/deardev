/**
 * deardev Matrix bridge plugin for OpenCode.
 *
 * Injects `DEARDEV_SESSION_KEY=opencode:<sessionID>` into agent shell commands
 * and streams incoming Matrix replies into the active OpenCode session via
 * `deardev mx watch` + `client.session.promptAsync(...)` with at-least-once ack.
 */

import { execFile, spawn, type ChildProcess } from "node:child_process";
import * as readline from "node:readline";
import type { Plugin } from "@opencode-ai/plugin";

const DEARDEV_BIN = process.env.DEARDEV_BIN || "deardev";
const CONNECT_RE = /\bdeardev\b[^\n]*\bmx\b[^\n]*\bconnect\b/;

interface WatchFrame {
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

function runDeardev(args: string[]): Promise<boolean> {
	return new Promise((resolve) => {
		execFile(DEARDEV_BIN, args, { env: process.env }, (err) => {
			resolve(!err);
		});
	});
}

export const DeardevMXPlugin: Plugin = async ({ client }) => {
	if (isManagedTask()) {
		return {};
	}

	const watchers = new Map<string, ChildProcess>();
	const chains = new Map<string, Promise<void>>();
	let disposed = false;

	const stopWatcher = (sessionID: string) => {
		const child = watchers.get(sessionID);
		if (!child) {
			return;
		}
		watchers.delete(sessionID);
		try {
			child.kill("SIGTERM");
		} catch {
			// Ignore already exited child.
		}
	};

	const stopAll = () => {
		for (const id of Array.from(watchers.keys())) {
			stopWatcher(id);
		}
	};

	const ensureWatcher = (sessionID: string) => {
		if (!sessionID || disposed || isManagedTask()) {
			return;
		}
		const existing = watchers.get(sessionID);
		if (existing && !existing.killed && existing.exitCode === null) {
			return;
		}
		const sessionKey = `opencode:${sessionID}`;
		const child = spawn(DEARDEV_BIN, ["mx", "watch", "--session-key", sessionKey], {
			env: process.env,
			stdio: ["ignore", "pipe", "pipe"],
		});
		watchers.set(sessionID, child);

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
			const text = formatMatrixMessage(frame);
			const prev = chains.get(sessionID) ?? Promise.resolve();
			const next = prev.then(async () => {
				try {
					const res = await client.session.promptAsync({
						path: { id: sessionID },
						body: { parts: [{ type: "text", text }] },
					});
					if ((res as { error?: unknown } | undefined)?.error) {
						return;
					}
					await runDeardev(["mx", "inbox", "--session-key", sessionKey, "--ack", String(seq)]);
				} catch {
					// Leave message unacked so a subsequent reconnect can redeliver it.
				}
			});
			chains.set(sessionID, next);
		});

		const cleanup = () => {
			rl.close();
			if (watchers.get(sessionID) === child) {
				watchers.delete(sessionID);
			}
		};
		child.on("close", cleanup);
		child.on("error", cleanup);
	};

	process.once("exit", () => {
		stopAll();
	});

	return {
		"shell.env": async (input, output) => {
			if (input.sessionID && !isManagedTask()) {
				output.env.DEARDEV_SESSION_KEY = `opencode:${input.sessionID}`;
			}
		},
		"tool.execute.after": async (input) => {
			if (!input.sessionID) {
				return;
			}
			const cmd = (input.args as { command?: unknown } | undefined)?.command;
			if (typeof cmd === "string" && CONNECT_RE.test(cmd)) {
				ensureWatcher(input.sessionID);
			}
		},
		event: async ({ event }) => {
			const type = (event as { type?: string }).type;
			const props = (event as { properties?: { info?: { id?: string }; sessionID?: string } }).properties;
			const sessionID = props?.info?.id ?? props?.sessionID;
			if (!sessionID) {
				return;
			}
			if (type === "session.deleted") {
				stopWatcher(sessionID);
			} else if (type === "session.created") {
				ensureWatcher(sessionID);
			}
		},
		dispose: async () => {
			disposed = true;
			stopAll();
		},
	};
};
