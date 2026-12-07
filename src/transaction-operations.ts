import { createHash, randomUUID } from 'node:crypto';
import { link, mkdir, open, readFile, unlink } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';

import { z } from 'zod';

import type { BankyApi } from './banky-api.js';
import type { TransactionPreview, TransactionPreviews } from './transaction-previews.js';

const operationInput = z.strictObject({ reference: z.uuid() });
const operationSchema = z.discriminatedUnion('status', [
  z.object({ status: z.literal('completed'), transactionId: z.string().min(1) }),
  z.object({ status: z.literal('failed'), httpStatus: z.number().int().min(400).max(599) }),
  z.object({ status: z.literal('indeterminate') }),
]);
const createdSchema = z.object({ id: z.string().min(1) });
const journalEntrySchema = z.strictObject({
  ownerId: z.string().min(1),
  apiIdentity: z.string().length(64),
});
type JournalEntry = z.infer<typeof journalEntrySchema>;

const inputSchema = z.toJSONSchema(operationInput, { target: 'draft-7' });

export const confirmTransactionTool = {
  name: 'transactions_confirm',
  description: 'Record exactly the reviewed preview. Call only after the user explicitly approves its displayed details or confirms through the host. If the result is indeterminate, recover this reference before offering the same transaction again.',
  inputSchema,
  annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: true },
};

export const recoverTransactionTool = {
  name: 'transactions_recover',
  description: 'Check the result of an already submitted confirmation. May be used after restarting the MCP. An indeterminate result does not establish that the transaction failed.',
  inputSchema,
  annotations: { readOnlyHint: true, openWorldHint: true },
};

function defaultStateDirectory(): string {
  switch (process.platform) {
    case 'win32':
      return join(process.env.LOCALAPPDATA || join(homedir(), 'AppData', 'Local'), 'bany-mcp', 'operations');
    case 'darwin':
      return join(homedir(), 'Library', 'Application Support', 'bany-mcp', 'operations');
    default:
      return join(process.env.XDG_STATE_HOME || join(homedir(), '.local', 'state'), 'bany-mcp', 'operations');
  }
}

/** Coordinates explicit confirmation and read-only reconciliation for the local MCP. */
export class TransactionOperations {
  private readonly apiIdentity: string;
  private readonly pending = new Set<string>();

  constructor(
    private readonly api: BankyApi,
    private readonly previews: TransactionPreviews,
    private readonly stateDirectory = defaultStateDirectory(),
  ) {
    this.apiIdentity = createHash('sha256').update(api.endpoint).digest('hex');
  }

  /** Submit only an active preview, or resolve a previous submission with the same reference. */
  async confirm(args: unknown) {
    const input = operationInput.safeParse(args);
    if (!input.success) return { status: 'invalid_input', fields: ['reference'] };
    const { reference } = input.data;
    if (this.pending.has(reference)) return { status: 'indeterminate', reference };

    this.pending.add(reference);
    try {
      const previous = await this.readEntry(reference);
      if (previous) return await this.reconcile(reference, previous);

      const preview = this.previews.get(reference);
      if (!preview) return { status: 'invalid_preview' };

      const preflight = await this.operationStatus(reference, preview.ownerId);
      if (!preflight) return { status: 'api_unavailable', reference };
      if (preflight.status !== 'indeterminate') return preflight;

      const active = this.previews.take(reference);
      if (!active) return { status: 'invalid_preview' };

      const entry = { ownerId: active.ownerId, apiIdentity: this.apiIdentity };
      await this.recordEntry(reference, entry);
      const result = await this.createTransaction(reference, active);
      return result ?? await this.reconcile(reference, entry);
    } finally {
      this.pending.delete(reference);
    }
  }

  /** Query the result of a recorded submission without sending a transaction write. */
  async recover(args: unknown) {
    const input = operationInput.safeParse(args);
    if (!input.success) return { status: 'invalid_input', fields: ['reference'] };
    const { reference } = input.data;
    const entry = await this.readEntry(reference);
    if (!entry) return { status: 'unknown_reference', reference };
    return await this.reconcile(reference, entry);
  }

  private async createTransaction(reference: string, preview: TransactionPreview) {
    const { description, date, value } = preview;
    const path = preview.direction === 'transfer' ? 'transactions/transfer' : 'transactions';
    const details = preview.direction === 'transfer'
      ? { origin: preview.origin.id, destiny: preview.destiny.id }
      : { account: preview.account.id, category: preview.category.id, expectedDirection: preview.direction };

    try {
      const response = await this.api.authorizedRequest(path, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'idempotency-key': reference,
        },
        body: JSON.stringify({ description, date, value, ...details }),
      }, preview.ownerId);
      if (response.status !== 201) {
        await response.body?.cancel().catch(() => undefined);
        return;
      }
      const parsed = createdSchema.safeParse(await response.json());
      if (parsed.success) return { status: 'completed' as const, transactionId: parsed.data.id };
    } catch {
      // A connection failure can happen after the server commits.
    }
  }

  private async operationStatus(reference: string, ownerId: string) {
    try {
      const response = await this.api.authorizedRequest(
        `transactions/operations/${reference}`, { method: 'GET' }, ownerId,
      );
      if (response.status !== 200) {
        await response.body?.cancel().catch(() => undefined);
        return;
      }
      const result = operationSchema.safeParse(await response.json());
      if (result.success) return result.data;
    } catch {
      // Preserve indeterminate results when the server cannot be queried.
    }
  }

  private async reconcile(reference: string, entry: JournalEntry) {
    if (entry.apiIdentity === this.apiIdentity) {
      const result = await this.operationStatus(reference, entry.ownerId);
      if (result && result.status !== 'indeterminate') return result;
    }
    return { status: 'indeterminate', reference, guidance: 'Recover this confirmation before offering the same transaction again.' };
  }

  private async readEntry(reference: string): Promise<JournalEntry | undefined> {
    try {
      const body = await readFile(join(this.stateDirectory, `${reference}.json`), 'utf8');
      return journalEntrySchema.parse(JSON.parse(body));
    } catch (error) {
      if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return;
      throw new Error('The local Banky confirmation record could not be read.');
    }
  }

  private async recordEntry(reference: string, entry: JournalEntry): Promise<void> {
    const path = join(this.stateDirectory, `${reference}.json`);
    const temporary = join(this.stateDirectory, `${reference}.${randomUUID()}.tmp`);
    try {
      await mkdir(this.stateDirectory, { recursive: true, mode: 0o700 });
      const file = await open(temporary, 'wx', 0o600);
      try {
        await file.writeFile(JSON.stringify(entry), 'utf8');
        await file.sync();
      } finally {
        await file.close();
      }
      await link(temporary, path);
    } catch {
      throw new Error('The local Banky confirmation record could not be saved.');
    } finally {
      await unlink(temporary).catch(() => undefined);
    }
  }
}
