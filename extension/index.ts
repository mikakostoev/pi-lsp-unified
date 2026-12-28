/**
 * Unified LSP Extension for Pi — thin TypeScript shim.
 *
 * All heavy lifting (LSP clients, process manager, diagnostics store,
 * pagination cache, installer, trust) lives in the Rust daemon
 * `pi-lsp-core`. This shim only:
 *   - spawns the daemon lazily on session_start (never in the factory),
 *   - registers the 7 lsp_* tools and the /lsp command,
 *   - converts 1-based model positions to 0-based LSP positions,
 *   - appends auto-diagnostics to write/edit results (tool_result hook,
 *     hard time budget so a hung server can never stall the turn),
 *   - forwards warmup on read (only when config warmup=true),
 *   - handles trust + install prompts (fail-closed without UI).
 *
 * Binary resolution: $PI_LSP_CORE > <ext>/bin/pi-lsp-core > PATH.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { connect as netConnect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { createHash } from "node:crypto";
import { existsSync, statSync, accessSync, realpathSync, unlinkSync, constants as fsConstants } from "node:fs";
import { createInterface } from "node:readline";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

const EXT_DIR = dirname(fileURLToPath(import.meta.url));

function resolveDaemonBin(): string {
	if (process.env.PI_LSP_CORE) return process.env.PI_LSP_CORE;
	const bundled = join(EXT_DIR, "bin", "pi-lsp-core");
	try {
		if (existsSync(bundled) && statSync(bundled).isFile()) {
			accessSync(bundled, fsConstants.X_OK);
			return bundled;
		}
	} catch {
		/* fall through */
	}
	return "pi-lsp-core";
}

interface DaemonResult {
	text?: string;
	details?: Record<string, unknown>;
	[key: string]: unknown;
}

interface Pending {
	res: (v: unknown) => void;
	// eslint-disable-next-line @typescript-eslint/no-explicit-any
	rej: (e: any) => void;
	token: object;
	timer: NodeJS.Timeout;
	cleanup?: () => void;
}

function socketPathFor(cwd: string): string {
	let canon = cwd;
	try {
		canon = realpathSync(cwd);
	} catch {}
	const h = createHash("sha256").update(canon).digest("hex").slice(0, 16);
	return join(tmpdir(), `pi-lsp-${h}.sock`);
}

class DaemonClient {
	private child: ChildProcess | undefined;
	private socket: Socket | undefined;
	private sharedChild: ChildProcess | undefined;
	private socketPath: string | undefined;
	private dead = true;
	private shuttingDown = false;
	private pending = new Map<number, Pending>();
	private nextId = 1;
	private cwd: string;
	private spawnFailure: { at: number; error: Error } | undefined;

	constructor(cwd: string) {
		this.cwd = cwd;
		this.dead = true;
	}

	private handleLine(line: string, token: object): void {
		let msg: any;
		try {
			msg = JSON.parse(line);
		} catch {
			if (process.env.PI_LSP_LOG) process.stderr.write(`[pi-lsp] non-JSON line from daemon: ${line.slice(0, 200)}\n`);
			return;
		}
		if (typeof msg.id === "number") {
			const p = this.pending.get(msg.id);
			if (!p || p.token !== token) return;
			this.pending.delete(msg.id);
			clearTimeout(p.timer);
			p.cleanup?.();
			if (msg.error) {
				const err: any = new Error(msg.error.message || "daemon error");
				err.code = msg.error.code;
				p.rej(err);
			} else {
				p.res(msg.result);
			}
		}
	}

	private rejectPendingFor(token: object, err?: Error): void {
		for (const [id, p] of [...this.pending.entries()]) {
			if (p.token === token) {
				this.pending.delete(id);
				clearTimeout(p.timer);
				p.cleanup?.();
				p.rej(err ?? Object.assign(new Error("pi-lsp-core daemon exited"), { code: "CRASHED" }));
			}
		}
	}

	private isUsable(child: ChildProcess): boolean {
		return (
			child.exitCode === null &&
			child.signalCode === null &&
			!!child.stdin &&
			child.stdin.writable
		);
	}

	ensure(): ChildProcess {
		if (this.shuttingDown) throw new Error("LSP daemon is shutting down");
		if (this.child && !this.dead && this.isUsable(this.child)) return this.child;
		if (this.spawnFailure && Date.now() - this.spawnFailure.at < 5_000) {
			throw this.spawnFailure.error;
		}
		const bin = resolveDaemonBin();
		const child = spawn(bin, ["serve"], {
			cwd: this.cwd,
			stdio: ["pipe", "pipe", "pipe"],
			env: process.env,
		});
		this.child = child;
		this.dead = false;
		this.spawnFailure = undefined;

		const onExit = (err?: Error) => {
			if (this.child !== child) return; // stale handler for a previous daemon
			this.dead = true;
			this.child = undefined;
			if (err && (err as NodeJS.ErrnoException).code === "ENOENT") {
				this.spawnFailure = { at: Date.now(), error: err };
			}
			this.rejectPendingFor(child, err);
		};
		child.on("exit", () => onExit());
		child.on("error", (e: Error) => onExit(e));
		// Writing to a dead daemon's stdin raises EPIPE asynchronously; without
		// a listener that becomes an uncaught exception in the host process.
		child.stdin?.on("error", (e: Error) => onExit(e));
		const rl = createInterface({ input: child.stdout! });
		rl.on("line", (line: string) => this.handleLine(line, child));
		child.stderr?.on("data", (d: Buffer) => {
			if (process.env.PI_LSP_LOG) process.stderr.write(`[pi-lsp-core] ${d}`);
		});
		return child;
	}

	private callVia<T>(token: object, writeLine: (line: string) => void, method: string, params: unknown, timeoutMs: number, signal?: AbortSignal): Promise<T> {
		if (signal?.aborted) {
			const e: any = new Error("operation aborted");
			e.code = "ABORTED";
			return Promise.reject(e);
		}
		const id = this.nextId++;
		return new Promise<T>((resolve, reject) => {
			const timer = setTimeout(() => {
				this.pending.delete(id);
				reject(Object.assign(new Error(`${method} timed out after ${timeoutMs}ms`), { code: "TIMEOUT" }));
			}, timeoutMs);
			const entry: Pending = {
				token,
				timer,
				res: (v) => {
					clearTimeout(timer);
					resolve(v as T);
				},
				rej: (e) => {
					clearTimeout(timer);
					reject(e);
				},
			};
			if (signal) {
				const onAbort = () => {
					this.pending.delete(id);
					clearTimeout(timer);
					const e: any = new Error("operation aborted");
					e.code = "ABORTED";
					reject(e);
				};
				signal.addEventListener("abort", onAbort, { once: true });
				entry.cleanup = () => signal.removeEventListener("abort", onAbort);
			}
			this.pending.set(id, entry);
			try {
				writeLine(`${JSON.stringify({ id, method, params })}\n`);
			} catch (e) {
				this.pending.delete(id);
				clearTimeout(timer);
				reject(e);
			}
		});
	}

	async call<T = DaemonResult>(method: string, params: unknown = {}, timeoutMs = 35_000, signal?: AbortSignal): Promise<T> {
		await this.ensureAsync();
		if (this.socket) {
			const sock = this.socket;
			return this.callVia<T>(sock, (l) => { sock.write(l); }, method, params, timeoutMs, signal);
		}
		const child = this.child!;
		return this.callVia<T>(child, (l) => { child.stdin!.write(l); }, method, params, timeoutMs, signal);
	}

	private tryConnect(path: string, timeoutMs: number): Promise<Socket> {
		return new Promise<Socket>((resolve, reject) => {
			const sock = netConnect(path);
			const timer = setTimeout(() => {
				sock.destroy();
				reject(new Error("socket connect timeout"));
			}, timeoutMs);
			sock.once("connect", () => {
				clearTimeout(timer);
				resolve(sock);
			});
			sock.once("error", (e: Error) => {
				clearTimeout(timer);
				sock.destroy();
				reject(e);
			});
		});
	}

	private probePing(sock: Socket): Promise<void> {
		return new Promise<void>((resolve, reject) => {
			let buf = "";
			const cleanup = () => {
				clearTimeout(timer);
				sock.off("data", onData);
			};
			const timer = setTimeout(() => {
				cleanup();
				reject(new Error("daemon ping timeout"));
			}, 1500);
			const onData = (chunk: Buffer | string) => {
				buf += chunk.toString();
				const nl = buf.indexOf("\n");
				if (nl < 0) return;
				cleanup();
				try {
					const msg = JSON.parse(buf.slice(0, nl));
					if (msg && msg.id === 0 && msg.result) resolve();
					else reject(new Error("bad daemon ping response"));
				} catch (e) {
					reject(e as Error);
				}
			};
			sock.on("data", onData);
			sock.write(`${JSON.stringify({ id: 0, method: "ping", params: {} })}\n`);
		});
	}

	private attachSocket(sock: Socket, path: string): void {
		this.socket = sock;
		this.socketPath = path;
		this.dead = false;
		this.spawnFailure = undefined;
		let buf = "";
		sock.setEncoding("utf8");
		sock.on("data", (chunk: string) => {
			buf += chunk;
			let idx: number;
			while ((idx = buf.indexOf("\n")) >= 0) {
				const line = buf.slice(0, idx);
				buf = buf.slice(idx + 1);
				if (line.trim()) this.handleLine(line, sock);
			}
		});
		const gone = (err?: Error) => {
			if (this.socket !== sock) return;
			this.socket = undefined;
			this.socketPath = undefined;
			this.dead = true;
			this.rejectPendingFor(sock, err);
		};
		sock.on("error", (e: Error) => gone(e));
		sock.on("close", () => gone());
	}

	private spawnSharedDaemon(sockPath: string): Promise<boolean> {
		return new Promise<boolean>((resolve) => {
			let bin: string;
			try {
				bin = resolveDaemonBin();
			} catch {
				resolve(false);
				return;
			}
			const child = spawn(bin, ["serve"], {
				cwd: this.cwd,
				// Not detached: unref() below is enough for the daemon to
				// outlive this process, and setsid/detached spawns get
				// SIGKILLed by some process supervisors.
				stdio: ["ignore", "ignore", "pipe"],
				env: { ...process.env, PI_LSP_SOCKET: sockPath, PI_LSP_LINGER_MS: "300000" },
			});
			this.sharedChild = child;
			child.unref();
			child.stderr?.on("data", (d: Buffer) => {
				if (process.env.PI_LSP_LOG) process.stderr.write(`[pi-lsp-core] ${d}`);
			});
			child.on("error", (e: Error) => {
				if ((e as NodeJS.ErrnoException).code === "ENOENT") {
					this.spawnFailure = { at: Date.now(), error: e };
				}
				resolve(false);
			});
			child.on("exit", () => {
				if (this.sharedChild === child) this.sharedChild = undefined;
			});
			setTimeout(() => resolve(child.exitCode === null), 50);
		});
	}

	/// Prefer the shared socket daemon for this cwd (one daemon — hence one
	/// language server per (server, root) — across all Pi sessions). Falls
	/// back to the private stdio daemon when sockets are unavailable.
	private async ensureAsync(): Promise<void> {
		if (this.shuttingDown) throw new Error("LSP daemon is shutting down");
		if (this.socket && !this.socket.destroyed) return;
		if (this.child && !this.dead && this.isUsable(this.child)) return;
		if (this.spawnFailure && Date.now() - this.spawnFailure.at < 5_000) {
			throw this.spawnFailure.error;
		}
		if (process.platform !== "win32") {
			const sockPath = socketPathFor(this.cwd);
			const existing = await this.tryConnect(sockPath, 700).catch(() => undefined);
			if (existing) {
				try {
					await this.probePing(existing);
					this.attachSocket(existing, sockPath);
					return;
				} catch {
					existing.destroy();
				}
			}
			try {
				if (existsSync(sockPath)) unlinkSync(sockPath);
			} catch {}
			if (await this.spawnSharedDaemon(sockPath)) {
				const deadline = Date.now() + 3_000;
				while (Date.now() < deadline) {
					const s = await this.tryConnect(sockPath, 400).catch(() => undefined);
					if (s) {
						try {
							await this.probePing(s);
							this.attachSocket(s, sockPath);
							return;
						} catch {
							s.destroy();
						}
					}
					await new Promise((r) => setTimeout(r, 100));
				}
			}
		}
		this.ensure();
	}

	async shutdown(): Promise<void> {
		this.shuttingDown = true;
		if (this.socket) {
			// Shared daemon: just disconnect. It lingers for other sessions
			// and stops its language servers after the linger window.
			const sock = this.socket;
			this.socket = undefined;
			this.socketPath = undefined;
			this.dead = true;
			this.rejectPendingFor(sock);
			try { sock.destroy(); } catch {}
			return;
		}
		const child = this.child;
		if (!child) return;
		// Talk to the *existing* daemon directly — going through call() would
		// respawn a fresh daemon just to shut it down again.
		try {
			await this.callVia(child, (l) => { child.stdin!.write(l); }, "shutdown", {}, 3_000);
		} catch {
			/* daemon may already be gone */
		}
		try {
			child.stdin?.end();
		} catch {}
		const exited = new Promise<void>((r) => child.once("exit", () => r()));
		const giveUp = new Promise<void>((r) => setTimeout(r, 12_000));
		await Promise.race([exited, giveUp]);
		if (child.exitCode === null && child.signalCode === null) {
			try {
				child.kill("SIGTERM");
			} catch {}
			await Promise.race([exited, new Promise<void>((r) => setTimeout(r, 2_000))]);
		}
		if (child.exitCode === null && child.signalCode === null) {
			try {
				child.kill("SIGKILL");
			} catch {}
		}
		if (this.child === child) {
			this.child = undefined;
			this.dead = true;
		}
	}
}

const EXT_TO_SERVER: Record<string, string> = {
	".rs": "rust-analyzer",
	".py": "pyright",
	".pyi": "pyright",
	".ts": "vtsls",
	".tsx": "vtsls",
	".js": "vtsls",
	".jsx": "vtsls",
	".mjs": "vtsls",
	".cjs": "vtsls",
	".go": "gopls",
	".java": "jdtls",
	".c": "clangd",
	".h": "clangd",
	".cpp": "clangd",
	".cc": "clangd",
	".cxx": "clangd",
	".hpp": "clangd",
	".hh": "clangd",
	".hxx": "clangd",
	".json": "jsonls",
	".jsonc": "jsonls",
	".yaml": "yamlls",
	".yml": "yamlls",
};

function serverIdForFile(filePath: string): string | undefined {
	const dot = filePath.lastIndexOf(".");
	if (dot < 0) return undefined;
	return EXT_TO_SERVER[filePath.slice(dot).toLowerCase()];
}

const SERVER_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;
const VERSION_RE = /^[A-Za-z0-9][A-Za-z0-9._+-]*$/;

export default function (pi: ExtensionAPI) {
	let daemon: DaemonClient | undefined;
	let ctxRef: ExtensionContext | undefined;
	let configCache: { at: number; value: unknown } | undefined;
	const debounceTimers = new Map<
		string,
		{ timer: NodeJS.Timeout; promise: Promise<void>; resolve: () => void; firstAt: number }
	>();
	const inflightInstalls = new Map<string, Promise<unknown>>();
	const inflightWarmups = new Set<string>();

	function requireDaemon(): DaemonClient {
		if (!daemon) throw new Error("Unified LSP daemon unavailable (session has not started yet)");
		return daemon;
	}

	async function getConfig(): Promise<any> {
		if (configCache && Date.now() - configCache.at < 30_000) return configCache.value;
		const cfg = await requireDaemon().call("config", {}, 5_000);
		configCache = { at: Date.now(), value: cfg };
		return cfg;
	}

	function debounce(path: string, ms: number): Promise<void> {
		const clamped = Math.max(0, Math.min(ms, 5_000));
		const existing = debounceTimers.get(path);
		if (existing) {
			clearTimeout(existing.timer);
			// Cap total coalescing wait so a stream of edits cannot starve
			// diagnostics forever.
			const remaining = Math.max(0, 2_000 - (Date.now() - existing.firstAt));
			const delay = Math.min(clamped, remaining);
			existing.timer = setTimeout(() => {
				debounceTimers.delete(path);
				existing.resolve();
			}, delay);
			return existing.promise;
		}
		let resolve!: () => void;
		const promise = new Promise<void>((r) => (resolve = r));
		const timer = setTimeout(() => {
			debounceTimers.delete(path);
			resolve();
		}, clamped);
		debounceTimers.set(path, { timer, promise, resolve, firstAt: Date.now() });
		return promise;
	}

	function resolveAllDebounces(): void {
		for (const entry of debounceTimers.values()) {
			clearTimeout(entry.timer);
			entry.resolve();
		}
		debounceTimers.clear();
	}

	async function refreshStatus(ctx: ExtensionContext): Promise<void> {
		try {
			const st: any = await requireDaemon().call("status", {}, 5_000);
			const installed = (st.catalog ?? []).filter((s: any) => s.installed).length;
			ctx.ui.setStatus("lsp", `LSP: ${st.runningCount ?? 0} running · ${installed}/${(st.catalog ?? []).length} installed`);
		} catch {
			ctx.ui.setStatus("lsp", "LSP: daemon unavailable");
		}
	}

	/** Retry once after prompting to install a missing server (installMode=prompt). */
	async function withInstallRetry<T>(
		ctx: ExtensionContext,
		fn: () => Promise<T>,
		serverIdOf: () => string | undefined,
		signal?: AbortSignal,
	): Promise<T> {
		try {
			return await fn();
		} catch (e: any) {
			if (e?.code !== "NOT_INSTALLED" || !ctx.hasUI || signal?.aborted) throw e;
			let cfg: any;
			try {
				cfg = await getConfig();
			} catch {
				throw e;
			}
			if (cfg.installMode !== "prompt" || signal?.aborted) throw e;
			const serverId = serverIdOf();
			if (!serverId || !SERVER_ID_RE.test(serverId)) throw e;
			// Dedupe parallel prompts/installs for the same server.
			let installPromise = inflightInstalls.get(serverId);
			if (!installPromise) {
				installPromise = (async () => {
					const ok = await ctx.ui.confirm(
						`Install ${serverId}?`,
						`Language server '${serverId}' is not installed. Run managed install?`,
					);
					if (!ok) throw e;
					if (signal?.aborted) throw e;
					await requireDaemon().call("install", { serverId }, 600_000, signal);
				})();
				inflightInstalls.set(serverId, installPromise);
				installPromise.finally(() => inflightInstalls.delete(serverId)).catch(() => {});
			}
			await installPromise;
			if (signal?.aborted) throw e;
			configCache = undefined;
			return fn();
		}
	}

	function toolResult(result: DaemonResult) {
		return {
			content: [{ type: "text" as const, text: result.text ?? "" }],
			details: result.details ?? result,
		};
	}

	const posSchema = {
		filePath: Type.String({ description: "Path to the file (absolute or relative to cwd)" }),
		line: Type.Integer({ minimum: 1, description: "1-based line number" }),
		column: Type.Integer({ minimum: 1, description: "1-based column (UTF-16 code units)" }),
	};

	function registerPositional(
		name: string,
		label: string,
		description: string,
		method: string,
		extraSchema: Record<string, unknown> = {},
		guideline?: string,
		passThrough: string[] = [],
	) {
		pi.registerTool({
			name,
			label,
			description,
			promptSnippet: description,
			promptGuidelines: [guideline ?? `Use ${name} to ${description.toLowerCase()}`],
			parameters: Type.Object({ ...posSchema, ...extraSchema }),
			async execute(_id: string, params: any, signal: AbortSignal | undefined, _onUpdate: unknown, ctx: ExtensionContext) {
				const d = requireDaemon();
				const run = () =>
					d.call(
						method,
						{
							file: params.filePath,
							line: params.line - 1,
							character: params.column - 1,
							...(params.includeDeclaration !== undefined ? { includeDeclaration: params.includeDeclaration } : {}),
							...Object.fromEntries(passThrough.filter((k) => params[k] !== undefined).map((k) => [k, params[k]])),
						},
						35_000,
						signal,
					);
				const result = await withInstallRetry(ctx, run, () => serverIdForFile(params.filePath), signal);
				return toolResult(result);
			},
		});
	}

	pi.registerTool({
		name: "lsp_diagnostics",
		label: "LSP Diagnostics",
		description: "Read RECORDED diagnostics (errors/warnings) for a file. Requires filePath. Starts no server; diagnostics are auto-appended after write/edit.",
		promptSnippet: "Get LSP diagnostics (errors/warnings) for a file",
		promptGuidelines: ["Use lsp_diagnostics to check a file for errors after edits"],
		parameters: Type.Object({ filePath: Type.String() }),
		async execute(_id: string, params: any, signal?: AbortSignal) {
			return toolResult(await requireDaemon().call("diagnostics", { file: params.filePath }, 35_000, signal));
		},
	});

	registerPositional(
		"lsp_hover",
		"LSP Hover",
		"Type, signature and docs for the symbol AT a position. Requires filePath+line+column (1-based). Not for finding definitions/usages by name — use code_search.",
		"hover",
		{},
		"Use lsp_hover only at a known file+line+column when you need that symbol's type/signature/docs",
	);
	registerPositional(
		"lsp_definition",
		"LSP Definition",
		"Definition of the symbol AT a position. Requires filePath+line+column (1-based). To find a definition by name with no position, use code_search with mode=definition.",
		"definition",
		{},
		"Use lsp_definition at a known position; to find a definition by name use code_search mode=definition",
	);
	registerPositional(
		"lsp_references",
		"LSP References",
		"All semantic usages of the symbol AT a position. Requires filePath+line+column (1-based); optional includeDeclaration. By name (no position), use code_search with mode=references, not grep.",
		"references",
		{ includeDeclaration: Type.Optional(Type.Boolean({ description: "Include the declaration itself (default false)" })) },
		"Use lsp_references at a known position for semantic usages; by name use code_search mode=references, not grep",
	);
	registerPositional(
		"lsp_implementation",
		"LSP Implementation",
		"Implementations of the interface/trait AT a position. Requires filePath+line+column (1-based). By name, use code_search with mode=implementations.",
		"implementation",
		{},
		"Use lsp_implementation at a known position for implementations; by name use code_search mode=implementations",
	);

	registerPositional(
		"lsp_rename",
		"LSP Rename",
		"Rename the symbol AT a position across the workspace (server-computed WorkspaceEdit). Requires filePath+line+column (1-based) and newName. apply=false (default) only previews; apply=true writes the edits to disk.",
		"rename",
		{
			newName: Type.String({ description: "The new name for the symbol" }),
			apply: Type.Optional(Type.Boolean({ description: "Write edits to disk (default false = preview only)" })),
		},
		"Use lsp_rename at a known symbol position to rename it everywhere; preview first (apply=false), apply only when the preview matches intent",
		["newName", "apply"],
	);

	registerPositional(
		"lsp_code_action",
		"LSP Code Action",
		"List quick-fix/refactor code actions at a position, or run one by passing action (index or title substring) — running applies its edit and/or executes its server command. Requires filePath+line+column (1-based).",
		"codeAction",
		{
			action: Type.Optional(Type.Union([Type.Integer({ minimum: 0 }), Type.String()], { description: "Index or title substring of the action to run; omit to just list actions" })),
			only: Type.Optional(Type.Array(Type.String(), { description: "Filter by action kind prefixes, e.g. ['quickfix'] or ['source.organizeImports']" })),
		},
		"Use lsp_code_action to list fix/refactor options at an error or selection, then call again with action=<index or title> to apply one",
		["action", "only"],
	);

	pi.registerTool({
		name: "lsp_rename_file",
		label: "LSP Rename File",
		description: "Move/rename a file or folder (oldPath -> newPath) and let running servers rewrite imports/references via workspace/willRenameFiles. Applies resulting edits atomically (rollback on failure).",
		promptSnippet: "Rename/move a file and update imports via LSP",
		promptGuidelines: ["Use lsp_rename_file instead of plain mv for source files so imports are updated by the language server"],
		parameters: Type.Object({
			oldPath: Type.String({ description: "Current file/folder path" }),
			newPath: Type.String({ description: "Destination path" }),
		}),
		async execute(_id: string, params: any, signal: AbortSignal | undefined, _u: unknown, ctx: ExtensionContext) {
			const result = await withInstallRetry(
				ctx,
				() => requireDaemon().call("renameFile", { oldPath: params.oldPath, newPath: params.newPath }, 60_000, signal),
				() => serverIdForFile(params.oldPath),
				signal,
			);
			return toolResult(result);
		},
	});

	pi.registerTool({
		name: "lsp_capabilities",
		label: "LSP Capabilities",
		description: "Inspect a live language server's capabilities (and serverInfo) via filePath, or serverId+root for an already-running server (never starts one). Use to check whether rename/code actions/pull diagnostics are supported.",
		promptSnippet: "Show a language server's capabilities",
		promptGuidelines: ["Use lsp_capabilities to check feature support (rename, codeAction, diagnostics pull) before relying on it"],
		parameters: Type.Object({
			filePath: Type.Optional(Type.String({ description: "File whose server to inspect (may start it)" })),
			serverId: Type.Optional(Type.String({ description: "Server id for an already-running server" })),
			root: Type.Optional(Type.String({ description: "Workspace root when using serverId" })),
		}),
		async execute(_id: string, params: any, signal?: AbortSignal) {
			return toolResult(await requireDaemon().call("capabilities", {
				...(params.filePath ? { filePath: params.filePath } : {}),
				...(params.serverId ? { serverId: params.serverId } : {}),
				...(params.root ? { root: params.root } : {}),
			}, 35_000, signal));
		},
	});

	pi.registerTool({
		name: "lsp_request",
		label: "LSP Raw Request",
		description: "Send one raw LSP method (e.g. textDocument/hover, textDocument/formatting, callHierarchy/prepare) to a server. Target via filePath (+line+column for positions) or serverId (+root optional). $/methods, initialize and shutdown are refused. Advanced escape hatch when no dedicated tool exists.",
		promptSnippet: "Send a raw LSP request to a language server",
		promptGuidelines: ["Use lsp_request only for LSP methods with no dedicated tool (formatting, call hierarchy, type definition); prefer lsp_hover/lsp_definition/code_search for common lookups"],
		parameters: Type.Object({
			method: Type.String({ description: "LSP method, e.g. textDocument/formatting" }),
			params: Type.Optional(Type.Any({ description: "Raw LSP params object; textDocument and position are injected from filePath/line/column when absent" })),
			filePath: Type.Optional(Type.String()),
			line: Type.Optional(Type.Integer({ minimum: 1, description: "1-based line (with column)" })),
			column: Type.Optional(Type.Integer({ minimum: 1, description: "1-based column (with line)" })),
			serverId: Type.Optional(Type.String()),
			root: Type.Optional(Type.String()),
			timeoutMs: Type.Optional(Type.Integer({ minimum: 1000, maximum: 120000 })),
		}),
		async execute(_id: string, params: any, signal?: AbortSignal) {
			const req: Record<string, unknown> = {
				method: params.method,
				params: params.params ?? {},
				...(params.filePath ? { filePath: params.filePath } : {}),
				...(params.line !== undefined && params.column !== undefined ? { line: params.line - 1, character: params.column - 1 } : {}),
				...(params.serverId ? { serverId: params.serverId } : {}),
				...(params.root ? { root: params.root } : {}),
				...(params.timeoutMs !== undefined ? { timeoutMs: params.timeoutMs } : {}),
			};
			const callTimeout = Math.min((params.timeoutMs ?? 30_000) + 5_000, 130_000);
			return toolResult(await requireDaemon().call("request", req, callTimeout, signal));
		},
	});

	pi.registerTool({
		name: "lsp_document_symbols",
		label: "LSP Document Symbols",
		description: "List symbols defined in ONE file (classes, methods, functions, variables). Requires filePath. Not a project search — use code_search or lsp_workspace_symbols.",
		promptSnippet: "List symbols (functions/classes/methods) in a file",
		promptGuidelines: ["Use lsp_document_symbols to understand a file's structure before reading it fully"],
		parameters: Type.Object({ filePath: Type.String() }),
		async execute(_id: string, params: any, signal: AbortSignal | undefined, _u: unknown, ctx: ExtensionContext) {
			const result = await withInstallRetry(
				ctx,
				() => requireDaemon().call("documentSymbols", { file: params.filePath }, 35_000, signal),
				() => serverIdForFile(params.filePath),
				signal,
			);
			return toolResult(result);
		},
	});

	pi.registerTool({
		name: "lsp_workspace_symbols",
		label: "LSP Workspace Symbols",
		description: "Find symbols by name across RUNNING language servers; returns their locations. Requires query; optional serverId starts that server. For usages/callers of a symbol use code_search, not this.",
		promptSnippet: "Search for symbols across the workspace",
		promptGuidelines: ["Use lsp_workspace_symbols to locate symbols by name on running servers; for callers/usages use code_search"],
		parameters: Type.Object({
			query: Type.String(),
			serverId: Type.Optional(Type.String({ description: "Start this server if not running (e.g. typescript)" })),
		}),
		async execute(_id: string, params: any, signal: AbortSignal | undefined, _u: unknown, ctx: ExtensionContext) {
			const result = await withInstallRetry(
				ctx,
				() => requireDaemon().call("workspaceSymbols", { query: params.query, ...(params.serverId ? { serverId: params.serverId } : {}) }, 60_000, signal),
				() => params.serverId,
				signal,
			);
			return toolResult(result);
		},
	});

	pi.registerTool({
		name: "lsp_more",
		label: "LSP More",
		description: "Fetch the next page of a paginated lsp_* or code_search result. Requires resultId from that result's details.",
		promptSnippet: "Get the next page of paginated LSP results",
		promptGuidelines: ["Use lsp_more with the resultId from a previous lsp_* or code_search result to see more results"],
		parameters: Type.Object({ resultId: Type.String() }),
		async execute(_id: string, params: any, signal?: AbortSignal) {
			return toolResult(await requireDaemon().call("more", { resultId: params.resultId }, 35_000, signal));
		},
	});

	pi.registerTool({
		name: "code_search",
		label: "Code Search",
		description:
			"Search code by intent with automatic routing: semantic lookups (definition/usages/implementations of a symbol) go to LSP, literal text goes to text search — never grep for symbols. Requires query (symbol name or text); set mode explicitly when intent is known: definition|references|implementations|text; auto only when unsure. Optional filePath (+line+column) anchors the exact symbol; serverId forces a server; scopePath scopes text search. An empty LSP answer is returned as empty (no fallback); if the server is unavailable, labeled text matches are returned instead.",
		promptSnippet: "Search code by intent (definition/usages/implementations/text) with automatic LSP-vs-text routing",
		promptGuidelines: [
			"Use code_search instead of grep/bash for definitions, usages/callers, implementations, or any symbol-by-name search; set mode explicitly when you know the intent, leave auto only when unsure",
			"Reserve grep/bash text search for literal strings, logs, comments/TODOs, and files with no language server",
		],
		parameters: Type.Object({
			query: Type.String({ description: "Symbol name (e.g. getUser), intent phrase ('where is getUser used'), or literal text when mode=text" }),
			mode: Type.Optional(
				Type.Union([Type.Literal("auto"), Type.Literal("definition"), Type.Literal("references"), Type.Literal("implementations"), Type.Literal("text")], {
					description:
						"auto (default): daemon routes by intent; bare symbol name = definition. definition|references|implementations: force semantic LSP. text: force literal text search (gitignore-aware), starts no server. Empty LSP result and symbol-not-found are valid empty answers; only an unavailable server (not_installed/server_not_ready) falls back to labeled text matches.",
				}),
			),
			filePath: Type.Optional(Type.String({ description: "Anchor file: resolves the right server; with line+column, the exact symbol position (skips name resolution)" })),
			line: Type.Optional(Type.Integer({ minimum: 1, description: "1-based line of the symbol in filePath (must be paired with column)" })),
			column: Type.Optional(Type.Integer({ minimum: 1, description: "1-based column, UTF-16 code units (must be paired with line)" })),
			serverId: Type.Optional(Type.String({ description: "Force/start this server for name resolution (e.g. typescript)" })),
			scopePath: Type.Optional(Type.String({ description: "Directory/file to scope text search (default: session cwd)" })),
			includeDeclaration: Type.Optional(Type.Boolean({ description: "references: include the declaration itself (default false)" })),
		}),
		async execute(_id: string, params: any, signal?: AbortSignal) {
			// No install-retry prompt here by design: the daemon captures
			// NOT_INSTALLED as an unavailable-LSP outcome and returns labeled
			// text fallback instead of blocking on an interactive prompt.
			const result = await requireDaemon().call(
				"codeSearch",
				{
					query: params.query,
					mode: params.mode ?? "auto",
					...(params.filePath ? { file: params.filePath } : {}),
					...(params.line !== undefined ? { line: params.line - 1 } : {}),
					...(params.column !== undefined ? { character: params.column - 1 } : {}),
					...(params.serverId ? { serverId: params.serverId } : {}),
					...(params.scopePath ? { scopePath: params.scopePath } : {}),
					...(params.includeDeclaration !== undefined ? { includeDeclaration: params.includeDeclaration } : {}),
				},
				60_000,
				signal,
			);
			return toolResult(result);
		},
	});

	// ---- automatic diagnostics after write/edit ---------------------------
	pi.on("tool_result", async (event: any, ctx: ExtensionContext) => {
		if (event.toolName !== "write" && event.toolName !== "edit") return;
		if (event.isError) return;
		const path: string | undefined = event.input?.path;
		if (!path || !daemon) return;
		const d = daemon;
		const work = (async () => {
			try {
				const cfg = await getConfig().catch(() => undefined);
				const diagCfg = cfg?.diagnostics ?? {};
				if (diagCfg.afterWriteEdit === false) return undefined;
				await debounce(path, diagCfg.debounceMs ?? 300);
				const result: any = await d.call("checkDiagnostics", { file: path, waitMs: diagCfg.waitMs }, 40_000);
				const text: string = result?.text ?? "";
				if (!text) return undefined;
				return {
					content: [...(event.content ?? []), { type: "text", text: `\n\n${text}` }],
					details: { ...((event.details as object) ?? {}), lspDiagnostics: text },
				};
			} catch (e: any) {
				// Never fail write/edit because of diagnostics. Stay silent for
				// missing servers; surface other problems once, briefly.
				const silent =
					!e?.code ||
					e.code === "NOT_INSTALLED" ||
					e.code === "NOT_FOUND" ||
					e.code === "UNSUPPORTED" ||
					String(e?.message ?? "").includes("no language server configured");
				if (!silent) {
					ctx.ui.notify(`LSP diagnostics unavailable: ${e.message}`, "warning");
				}
				return undefined;
			}
		})();
		// Hard budget: the host awaits this hook, so a hung LSP must never
		// stall the whole turn. On timeout return the original result.
		return Promise.race([
			work,
			new Promise<undefined>((r) => setTimeout(() => r(undefined), 3_000)),
		]);
	});

	// ---- optional warmup on read ------------------------------------------
	pi.on("tool_call", async (event: any) => {
		if (event.toolName !== "read" || !daemon) return;
		const path: string | undefined = event.input?.path;
		if (!path || inflightWarmups.has(path)) return;
		const d = daemon;
		inflightWarmups.add(path);
		// Fire-and-forget; warmup=true in config and binary already installed.
		getConfig()
			.then((cfg: any) => {
				if (cfg?.warmup) return d.call("warmup", { file: path }, 20_000);
			})
			.catch(() => {})
			.finally(() => inflightWarmups.delete(path));
	});

	// ---- lifecycle ----------------------------------------------------------
	pi.on("session_start", async (_event: any, ctx: ExtensionContext) => {
		ctxRef = ctx;
		if (daemon) {
			await daemon.shutdown().catch(() => {});
			daemon = undefined;
		}
		resolveAllDebounces();
		configCache = undefined;
		daemon = new DaemonClient(ctx.cwd);
		ctx.ui.setStatus("lsp", "LSP: idle");
		try {
			const cfg: any = await daemon.call("config", {}, 10_000);
			configCache = { at: Date.now(), value: cfg };
			const untrusted = cfg?.project && !cfg.project.trusted ? cfg.project : undefined;
			if (untrusted) {
				if (ctx.hasUI) {
					const choice = await ctx.ui.select(
						"Trust project LSP config?",
						[`${untrusted.configPath} (sha256 ${String(untrusted.sha256).slice(0, 12)}…)`, "Trust once (this session)", "Trust always", "Reject"],
					);
					if (choice === "Trust once (this session)" || choice === "Trust always") {
						const mode = choice.startsWith("Trust once") ? "once" : "always";
						try {
							// Pass the hash the user was shown: the daemon re-reads
							// the file and refuses if it changed in the meantime.
							const res: any = await daemon.call("trustApprove", { mode, sha256: untrusted.sha256, root: untrusted.root }, 5_000);
							configCache = undefined;
							if (mode === "always") ctx.ui.notify(`Project LSP config trusted (sha256 pinned: ${String(res?.sha256 ?? "").slice(0, 12)}…).`, "info");
						} catch (e: any) {
							ctx.ui.notify(`Could not trust project LSP config: ${e?.message ?? e}`, "warning");
						}
					} else {
						ctx.ui.notify("Project LSP config rejected; using built-in server catalog only.", "warning");
					}
				} else {
					ctx.ui.notify(`Ignoring untrusted project LSP config at ${untrusted.configPath} (non-interactive session).`, "warning");
				}
			}
		} catch {
			ctx.ui.setStatus("lsp", "LSP: daemon unavailable");
		}
		refreshStatus(ctx).catch(() => {});
	});

	pi.on("session_shutdown", async () => {
		resolveAllDebounces();
		if (daemon) {
			await daemon.shutdown();
			daemon = undefined;
		}
	});

	// ---- /lsp command -------------------------------------------------------
	pi.registerCommand("lsp", {
		description: "Unified LSP: status | doctor [id] | install <id[@ver]> | update <id[@ver]|--all> | uninstall <id> | start [id] | restart [id] | stop [id]",
		handler: async (args: string, ctx: ExtensionContext) => {
			if (!daemon) daemon = new DaemonClient(ctx.cwd);
			const d = requireDaemon();
			const tokens = args.trim().split(/\s+/).filter(Boolean);
			const sub = (tokens[0] ?? "status").toLowerCase();
			const rest = tokens[1];
			const notify = (text: string) => ctx.ui.notify(text, "info");
			const fail = (text: string) => ctx.ui.notify(text, "error");
			if (tokens.length > 2 && !["install", "update"].includes(sub)) {
				return fail(`usage: /lsp ${sub} [serverId]`);
			}
			try {
				switch (sub) {
					case "status": {
						const st: any = await d.call("status", {}, 10_000);
						const lines: string[] = [`Unified LSP (pi-lsp-core ${st.version})`, ""];
						for (const s of st.catalog ?? []) {
							lines.push(`${s.installed ? "●" : "○"} ${s.id.padEnd(16)} ${s.displayName ?? ""} ${s.enabled === false ? "[disabled] " : ""}${s.installed ? `[${s.binarySource}]` : "— not installed"}`);
						}
						const running = st.running ?? [];
						lines.push("", running.length ? "Running:" : "No servers running (lazy start on first use).");
						for (const r of running) lines.push(`  ${r.serverId} @ ${r.root} pid=${r.pid ?? "?"} state=${r.state}`);
						if (st.project) lines.push("", `Project config: ${st.project.configPath} trusted=${st.project.trusted}`);
						for (const w of st.warnings ?? []) lines.push(`warning: ${w}`);
						notify(lines.join("\n"));
						break;
					}
					case "doctor": {
						if (rest && !SERVER_ID_RE.test(rest)) return fail(`invalid serverId '${rest}'`);
						const res: any = await d.call("doctor", rest ? { serverId: rest } : {}, 30_000);
						notify(res.text ?? JSON.stringify(res, null, 2));
						break;
					}
					case "install":
					case "update": {
						if (!rest) return fail(`usage: /lsp ${sub} <serverId[@version]>${sub === "update" ? " | --all" : ""}`);
						if (rest === "--all") {
							if (sub !== "update") return fail("/lsp install --all is not supported; use /lsp update --all");
							const res: any = await d.call("update", { all: true }, 900_000);
							notify(res.text ?? "done");
						} else {
							const at = rest.indexOf("@");
							const serverId = at >= 0 ? rest.slice(0, at) : rest;
							const version = at >= 0 ? rest.slice(at + 1) : undefined;
							if (!SERVER_ID_RE.test(serverId) || serverId.includes("..")) return fail(`invalid serverId '${serverId}'`);
							if (version !== undefined && !VERSION_RE.test(version)) return fail(`invalid version '${version}'`);
							const res: any = await d.call(sub, { serverId, ...(version ? { version } : {}) }, 900_000);
							notify(res.text ?? `done: ${serverId}`);
						}
						configCache = undefined;
						await refreshStatus(ctx);
						break;
					}
					case "uninstall": {
						if (!rest) return fail("usage: /lsp uninstall <serverId>");
						if (!SERVER_ID_RE.test(rest)) return fail(`invalid serverId '${rest}'`);
						const res: any = await d.call("uninstall", { serverId: rest }, 60_000);
						notify(res.text ?? "done");
						await refreshStatus(ctx);
						break;
					}
					case "start":
					case "restart":
					case "stop": {
						if (rest && !SERVER_ID_RE.test(rest)) return fail(`invalid serverId '${rest}'`);
						const res: any = await d.call(sub, rest ? { serverId: rest } : {}, 120_000);
						notify(res.text ?? "done");
						await refreshStatus(ctx);
						break;
					}
					default:
						notify("/lsp status | doctor [id] | install <id[@ver]> | update <id[@ver]|--all> | uninstall <id> | start [id] | restart [id] | stop [id]");
				}
			} catch (e: any) {
				ctx.ui.notify(`LSP error: ${e?.message ?? e}`, "error");
			}
		},
	});

	// ctxRef is retained for future use (status refreshes go through callers).
	void ctxRef;
}
