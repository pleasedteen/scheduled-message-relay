/**
 * 测试辅助：临时目录、启动真实 CLI 子进程、优雅停止。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
export const cliPath = path.join(repoRoot, 'src', 'cli.ts');

export function makeTempDir(prefix = 'eb-test-'): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

export function rmrf(target: string): void {
  fs.rmSync(target, { recursive: true, force: true });
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export interface StartedServer {
  baseUrl: string;
  child: ChildProcess;
  output: string[];
  stop: () => Promise<void>;
}

export interface StartCliOptions {
  dbPath: string;
  retentionMs?: number;
  extraArgs?: string[];
  env?: Record<string, string>;
  readyTimeoutMs?: number;
}

/** 以随机端口启动 `node src/cli.ts`，解析机器可读的 BROKER_READY 行。 */
export function startCliServer(options: StartCliOptions): Promise<StartedServer> {
  const args = [cliPath, '--db', options.dbPath, '--port', '0'];
  if (options.retentionMs !== undefined) {
    args.push('--retention-ms', String(options.retentionMs));
  }
  if (options.extraArgs) args.push(...options.extraArgs);

  const child = spawn(process.execPath, args, {
    env: { ...process.env, ...options.env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  const output: string[] = [];
  let stdoutBuffer = '';
  let settled = false;

  const stop = (): Promise<void> => stopChild(child);

  return new Promise<StartedServer>((resolve, reject) => {
    const fail = (message: string): void => {
      if (settled) return;
      settled = true;
      reject(new Error(`${message}\n--- child output ---\n${output.join('')}`));
    };

    child.stdout?.on('data', (chunk: Buffer) => {
      const text = chunk.toString();
      output.push(text);
      stdoutBuffer += text;
      const match = stdoutBuffer.match(/BROKER_READY\s+(https?:\/\/[^\s]+)/);
      if (match && !settled) {
        settled = true;
        resolve({ baseUrl: match[1], child, output, stop });
      }
      // 防止缓冲无限增长（保留最近 8KB 即可）。
      if (stdoutBuffer.length > 8192) stdoutBuffer = stdoutBuffer.slice(-8192);
    });
    child.stderr?.on('data', (chunk: Buffer) => {
      output.push(chunk.toString());
    });
    child.on('error', (err) => fail(`CLI 进程启动失败: ${err.message}`));
    child.on('exit', (code, signal) => {
      if (!settled) fail(`CLI 提前退出 code=${code} signal=${signal}`);
    });

    const timer = setTimeout(() => fail('等待 BROKER_READY 超时'), options.readyTimeoutMs ?? 20_000);
    timer.unref?.();
  });
}

export function stopChild(child: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) {
      resolve();
      return;
    }
    const killTimer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {
        /* ignore */
      }
    }, 5000);
    child.once('exit', () => {
      clearTimeout(killTimer);
      resolve();
    });
    try {
      child.kill('SIGTERM');
    } catch {
      clearTimeout(killTimer);
      resolve();
    }
  });
}
