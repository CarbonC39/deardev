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

function runDeardev(args: string[], timeout = 0): Promise<boolean> {
	return new Promise((resolve) => {
		execFile(DEARDEV_BIN, args, { env: process.env, timeout }, (err) => {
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
	const lastAckedSeq = new Map<string, number>();
	const completedSeq = new Map<string, number>();
	const wakeDeliveries = new Map<string, { seq: number; acknowledged: Promise<boolean> }>();
	const turns = new Map<string, { seq: number; wake?: { seq: number; acknowledged: Promise<boolean> } }>();
	const stateReports = new Map<string, Promise<void>>();

	const reportState = async (sessionID: string, state: "running" | "idle", seq = 0) => {
		const args = ["mx", "status", "--session-key", `opencode:${sessionID}`, "--agent", "opencode", "--state", state, "--pid", String(process.pid)];
		if (state === "idle") {
			args.push("--up-to-seq", String(seq));
		}
		const previous = stateReports.get(sessionID) ?? Promise.resolve();
		const next = previous.then(async () => { await runDeardev(args, 3000); });
		stateReports.set(sessionID, next);
		await next;
		if (stateReports.get(sessionID) === next) {
			stateReports.delete(sessionID);
		}
	};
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
			lastAckedSeq.delete(sessionID);
			completedSeq.delete(sessionID);
			wakeDeliveries.delete(sessionID);
			turns.delete(sessionID);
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
				let settle!: (acked: boolean) => void;
				const delivery = { seq, acknowledged: new Promise<boolean>((resolve) => { settle = resolve; }) };
				let accepted = false;
				if (!turns.has(sessionID)) {
					wakeDeliveries.set(sessionID, delivery);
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
					const acked = await runDeardev(ackArgs);
					if (acked && generations.get(sessionID) === myGen) {
						accepted = true;
						lastAckedSeq.set(sessionID, Math.max(lastAckedSeq.get(sessionID) ?? 0, seq));
					}
				} catch {
					// Leave this message unacked so a subsequent reconnect can redeliver it.
				} finally {
					settle(accepted);
					if (wakeDeliveries.get(sessionID) === delivery) {
						wakeDeliveries.delete(sessionID);
					}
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
				await reportState(input.sessionID, turns.has(input.sessionID) ? "running" : "idle");
				ensureWatcher(input.sessionID, true);
			}
		},
		event: async ({ event }) => {
			const type = (event as { type?: string }).type;
			const props = (event as {
				properties?: { info?: { id?: string }; sessionID?: string; status?: { type?: string } };
			}).properties;
			const sessionID = props?.info?.id ?? props?.sessionID;
			if (!sessionID) {
				return;
			}
			if (type === "session.deleted") {
				stopWatcher(sessionID);
				lastAckedSeq.delete(sessionID);
				completedSeq.delete(sessionID);
				wakeDeliveries.delete(sessionID);
				turns.delete(sessionID);
				await stateReports.get(sessionID);
				await runDeardev(["mx", "disconnect", "--session-key", `opencode:${sessionID}`], 3000);
			} else if (type === "session.created") {
				ensureWatcher(sessionID, false);
			} else if (type === "session.status" && props?.status?.type === "busy") {
				if (!turns.has(sessionID)) {
					turns.set(sessionID, { seq: lastAckedSeq.get(sessionID) ?? 0, wake: wakeDeliveries.get(sessionID) });
				}
				await reportState(sessionID, "running");
			} else if (type === "session.idle" || (type === "session.status" && props?.status?.type === "idle")) {
				const turn = turns.get(sessionID);
				turns.delete(sessionID);
				// Both idle events can fire. A duplicate must not acknowledge a newer follow-up.
				if (!turn) {
					return;
				}
				const myGen = generations.get(sessionID);
				const wake = turn.wake;
				const through = Math.max(turn.seq, wake && await wake.acknowledged ? wake.seq : 0);
				if (myGen === generations.get(sessionID) && !disposed) {
					const completed = Math.max(completedSeq.get(sessionID) ?? 0, through);
					completedSeq.set(sessionID, completed);
					if (!turns.has(sessionID)) await reportState(sessionID, "idle", completed);
				}
			}
		},
		dispose: async () => {
			disposed = true;
			stopAll();
		},
	};
};
