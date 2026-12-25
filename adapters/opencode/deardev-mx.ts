/**
 * deardev Matrix bridge plugin for OpenCode.
 *
 * Injects `DEARDEV_SESSION_KEY=opencode:<sessionID>` into agent shell commands
 * and streams incoming Matrix replies into the active OpenCode session via
 * `deardev mx watch` + `client.session.promptAsync(...)` with exact per-message ack.
 */

import { execFile, spawn, type ChildProcess } from "node:child_process";
import * as readline from "node:readline";
import type { Plugin } from "@opencode-ai/plugin";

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
	const generations = new Map<string, number>();
	const chains = new Map<string, Promise<void>>();
	let disposed = false;

	const bumpGeneration = (sessionID: string): number => {
		const next = (generations.get(sessionID) ?? 0) + 1;
		generations.set(sessionID, next);
		return next;
	};

	const stopWatcher = (sessionID: string) => {
		bumpGeneration(sessionID);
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

	const ensureWatcher = (sessionID: string, restart = false) => {
		if (!sessionID || disposed || isManagedTask()) {
			return;
		}
		if (restart) {
			stopWatcher(sessionID);
		} else {
			const existing = watchers.get(sessionID);
			if (existing && !existing.killed && existing.exitCode === null) {
				return;
			}
		}
		const myGen = bumpGeneration(sessionID);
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
			const connID = frame.connection_id ?? "";
			const text = formatMatrixMessage(frame);
			const prev = chains.get(sessionID) ?? Promise.resolve();
			const next = prev.then(async () => {
				if (disposed || generations.get(sessionID) !== myGen || isManagedTask()) {
					return;
				}
				try {
					const res = await client.session.promptAsync({
						path: { id: sessionID },
						body: { parts: [{ type: "text", text }] },
					});
					if ((res as { error?: unknown } | undefined)?.error) {
						return;
					}
					const ackArgs = connID
						? ["mx", "inbox", "--connection", connID, "--ack", String(seq), "--exact"]
						: ["mx", "inbox", "--session-key", sessionKey, "--ack", String(seq), "--exact"];
					await runDeardev(ackArgs);
				} catch {
					// Leave only this exact message unacked so a subsequent reconnect can redeliver it.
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
				// Always restart on reconnect so the watcher binds to the newest connection.
				ensureWatcher(input.sessionID, true);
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
				ensureWatcher(sessionID, false);
			}
		},
		dispose: async () => {
			disposed = true;
			stopAll();
		},
	};
};
