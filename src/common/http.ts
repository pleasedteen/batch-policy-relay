import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';

/**
 * 极简 HTTP 路由：
 *   router.add('POST', '/channels/:ch/flush', handler)
 * handler 收到 (params, body, req, res)，返回值自动以 JSON 200 响应；
 * 抛出 HttpError 会按其 status 响应，其余异常按 500 响应。
 */
export class HttpError extends Error {
  constructor(public status: number, message: string, public code?: string) {
    super(message);
    this.name = 'HttpError';
  }
}

/** 出站 HTTP 调用失败：保留状态码与服务端业务码（如 CHANNEL_MIGRATED），便于调用方分流 */
export class HttpCallError extends Error {
  constructor(
    public status: number,
    public method: string,
    public path: string,
    message: string,
    public code?: string,
    public body?: unknown,
  ) {
    super(message);
    this.name = 'HttpCallError';
  }
}

type Handler = (
  params: Record<string, string>,
  body: any,
  req: IncomingMessage,
  res: ServerResponse,
) => Promise<unknown> | unknown;

interface Route {
  method: string;
  segments: string[];
  handler: Handler;
}

export class Router {
  private routes: Route[] = [];

  add(method: string, pattern: string, handler: Handler): void {
    this.routes.push({ method, segments: pattern.split('/').filter(Boolean), handler });
  }

  private match(method: string, pathname: string): { route: Route; params: Record<string, string> } | null {
    const parts = pathname.split('/').filter(Boolean);
    for (const route of this.routes) {
      if (route.method !== method || route.segments.length !== parts.length) continue;
      const params: Record<string, string> = {};
      let ok = true;
      for (let i = 0; i < parts.length; i++) {
        const pat = route.segments[i];
        if (pat.startsWith(':')) params[pat.slice(1)] = decodeURIComponent(parts[i]);
        else if (pat !== parts[i]) { ok = false; break; }
      }
      if (ok) return { route, params };
    }
    return null;
  }

  listen(port: number, name: string): Promise<Server> {
    const server = createServer(async (req, res) => {
      try {
        const url = new URL(req.url ?? '/', 'http://localhost');
        const m = this.match(req.method ?? '', url.pathname);
        if (!m) throw new HttpError(404, `no route: ${req.method} ${url.pathname}`);
        const body = await readJsonBody(req);
        const data = await m.route.handler(m.params, body, req, res);
        if (!res.headersSent) sendJson(res, 200, { ok: true, data });
      } catch (e) {
        if (!res.headersSent) {
          const status = e instanceof HttpError ? e.status : 500;
          const code = e instanceof HttpError ? e.code : undefined;
          sendJson(res, status, { ok: false, error: (e as Error).message ?? String(e), ...(code ? { code } : {}) });
        }
      }
    });
    return new Promise((resolve) => {
      server.listen(port, () => {
        log(name, `listening on http://localhost:${port}`);
        resolve(server);
      });
    });
  }
}

export function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const buf = Buffer.from(JSON.stringify(payload));
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'content-length': buf.length });
  res.end(buf);
}

export function readJsonBody(req: IncomingMessage): Promise<any> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch (e) {
        reject(new HttpError(400, `invalid JSON body: ${(e as Error).message}`));
      }
    });
    req.on('error', reject);
  });
}

/** 带统一超时的 HTTP 客户端，仅依赖 Node 内置模块 */
export async function httpCall<T = any>(
  method: string,
  port: number,
  path: string,
  body?: unknown,
  timeoutMs = 5000,
): Promise<T> {
  const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
  return new Promise<T>((resolve, reject) => {
    const req = httpRequest(
      {
        method,
        port,
        path,
        headers: payload ? { 'content-type': 'application/json', 'content-length': payload.length } : {},
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c: Buffer) => chunks.push(c));
        res.on('end', () => {
          const text = Buffer.concat(chunks).toString('utf8');
          let parsed: any;
          try { parsed = text ? JSON.parse(text) : {}; } catch { parsed = { ok: false, error: text }; }
          if ((res.statusCode ?? 500) >= 400 || parsed.ok === false) {
            const msg = `HTTP ${res.statusCode} ${method} ${path}: ${parsed.error ?? text}`;
            reject(new HttpCallError(res.statusCode ?? 500, method, path, msg, parsed.code as string | undefined, parsed));
            return;
          }
          resolve(parsed.data as T);
        });
      },
    );
    req.setTimeout(timeoutMs, () => req.destroy(new Error(`timeout after ${timeoutMs}ms`)));
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

// 延迟 import 以避免顶层类型循环，纯运行时无副作用
import { request as httpRequest } from 'node:http';

export function log(name: string, msg: string): void {
  const t = new Date().toISOString().slice(11, 23);
  process.stdout.write(`[${t}] [${name}] ${msg}\n`);
}
