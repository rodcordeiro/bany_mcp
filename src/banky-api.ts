import { z } from 'zod';

import type { AppConfig } from './config.js';

const sessionSchema = z.object({ accessToken: z.string().min(1) });
const ownerSchema = z.object({ id: z.string().min(1) });

export const accountSchema = z.object({
  id: z.string().min(1),
  name: z.string().min(1),
});

const categoryFields = accountSchema.extend({
  positive: z.boolean(),
  internal: z.boolean(),
});

export const categorySchema = categoryFields.extend({
  subcategories: z.array(categoryFields).optional(),
});

/** Authenticated API connection for the locally configured Banky account. */
export class BankyApi {
  private accessToken?: Promise<string>;
  private readonly baseUrl: URL;

  constructor(
    apiUrl: string,
    private readonly username: string,
    private readonly password: string,
  ) {
    this.baseUrl = new URL(apiUrl);
    this.baseUrl.pathname = this.baseUrl.pathname.replace(/\/?$/, '/');
  }

  /** Enable API tools only when the local connection settings are complete. */
  static fromConfig(config: AppConfig): BankyApi | undefined {
    const { BANKY_API_URL, BANKY_API_USERNAME, BANKY_API_PASSWORD } = config;
    if (BANKY_API_URL && BANKY_API_USERNAME && BANKY_API_PASSWORD) {
      return new BankyApi(BANKY_API_URL, BANKY_API_USERNAME, BANKY_API_PASSWORD);
    }
  }

  /** Canonical endpoint for binding local confirmation records to this API. */
  get endpoint(): string {
    return this.baseUrl.href;
  }

  /** Obtain the owner from the authenticated session, independent of analytics filters. */
  async ownerId(): Promise<string> {
    return (await this.get('users/me', ownerSchema)).id;
  }

  /** Read a paginated catalog through an owner-scoped API endpoint. */
  async list<T>(path: string, item: z.ZodType<T>): Promise<T[]> {
    const schema = z.object({
      items: z.array(item),
      meta: z.object({ hasNext: z.boolean(), currentPage: z.number().int() }),
    });
    const items: T[] = [];
    let page = 1;
    while (true) {
      const response = await this.get(`${path}?page=${page}&limit=50`, schema);
      if (response.meta.currentPage !== page || (response.meta.hasNext && !response.items.length)) {
        throw new Error('Banky API returned invalid pagination.');
      }
      items.push(...response.items);
      if (!response.meta.hasNext) return items;
      page += 1;
    }
  }

  private async get<T>(path: string, schema: z.ZodType<T>): Promise<T> {
    const response = await this.authorizedRequest(path, { method: 'GET' });
    return this.decode(response, schema);
  }

  /** Send an authenticated request, renewing the session once after a 401. */
  async authorizedRequest(path: string, request: RequestInit, ownerId?: string): Promise<Response> {
    const session = this.session();
    let response = await this.sendAuthorized(path, request, await session, ownerId);
    if (response.status === 401) {
      await response.body?.cancel().catch(() => undefined);
      if (this.accessToken === session) this.accessToken = undefined;
      response = await this.sendAuthorized(path, request, await this.session(), ownerId);
    }
    if (response.status === 401) {
      await response.body?.cancel().catch(() => undefined);
      throw new Error('Banky API did not authorize the configured account.');
    }
    return response;
  }

  private async sendAuthorized(
    path: string,
    request: RequestInit,
    token: string,
    ownerId?: string,
  ): Promise<Response> {
    if (ownerId !== undefined) {
      const identity = await this.send('users/me', this.withAuthorization({ method: 'GET' }, token));
      if (identity.status === 401) return identity;
      const owner = await this.decode(identity, ownerSchema);
      if (owner.id !== ownerId) {
        throw new Error('The configured Banky account differs from the confirmation account.');
      }
    }
    return this.send(path, this.withAuthorization(request, token));
  }

  private withAuthorization(request: RequestInit, token: string): RequestInit {
    const headers = new Headers(request.headers);
    headers.set('authorization', `Bearer ${token}`);
    return { ...request, headers };
  }

  private session(): Promise<string> {
    this.accessToken ??= this.login().catch((error: unknown) => {
      this.accessToken = undefined;
      throw error;
    });
    return this.accessToken;
  }

  private async login(): Promise<string> {
    const response = await this.send('auth/login', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ username: this.username, password: this.password }),
    });
    if (!response.ok) {
      await response.body?.cancel().catch(() => undefined);
      throw new Error('Banky API login failed. Check the local connection and credentials.');
    }
    return (await this.decode(response, sessionSchema)).accessToken;
  }

  private async send(path: string, request: RequestInit): Promise<Response> {
    const url = new URL(path, this.baseUrl);
    if (url.origin !== this.baseUrl.origin || !url.pathname.startsWith(this.baseUrl.pathname)) {
      throw new Error('Banky API request path is invalid.');
    }

    try {
      return await fetch(url, {
        ...request,
        redirect: 'error',
        signal: AbortSignal.timeout(10_000),
      });
    } catch {
      throw new Error('Banky API is unavailable or did not respond in time.');
    }
  }

  private async decode<T>(response: Response, schema: z.ZodType<T>): Promise<T> {
    if (!response.ok) {
      await response.body?.cancel().catch(() => undefined);
      throw new Error(`Banky API request failed (HTTP ${response.status}).`);
    }
    const decoded = schema.safeParse(await response.json().catch(() => undefined));
    if (!decoded.success) throw new Error('Banky API returned an unexpected response.');
    return decoded.data;
  }
}
