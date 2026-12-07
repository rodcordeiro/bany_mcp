import { randomUUID } from 'node:crypto';

import { z } from 'zod';

import { accountSchema, categorySchema, type BankyApi } from './banky-api.js';

const previewLifetimeMs = 10 * 60 * 1000;
const direction = z.enum(['credit', 'debit']);
const nonempty = z.string().trim().min(1);
const earliestTransactionDate = '1970-01-02';
const latestTransactionDate = '2038-01-19';
const descriptionRequirement = 'Use a description between 1 and 255 characters.';
const dateRequirement = `Use YYYY-MM-DD between ${earliestTransactionDate} and ${latestTransactionDate}.`;
const transactionDate = z.iso.date()
  .refine(value => value >= earliestTransactionDate && value <= latestTransactionDate)
  .describe(dateRequirement);
const accountChoice = accountSchema.pick({ id: true, name: true });
type Choice = z.infer<typeof accountChoice>;

const prepareInput = z.strictObject({
  direction: direction.optional(),
  value: z.number().finite().positive().optional(),
  description: nonempty
    .refine(value => Array.from(value).length <= 255)
    .describe(descriptionRequirement)
    .optional(),
  account: nonempty.optional(),
  category: nonempty.optional(),
  date: transactionDate.optional(),
});

export const prepareTransactionTool = {
  name: 'transactions_prepare',
  description: 'Prepare a single credit or debit for review. Display the complete preview and ask for explicit confirmation before requesting a write. No transaction is recorded by this tool.',
  inputSchema: z.toJSONSchema(prepareInput, { target: 'draft-7' }),
  annotations: { readOnlyHint: true, openWorldHint: true },
};

export type TransactionPreview = {
  reference: string;
  ownerId: string;
  expiresAt: number;
  direction: z.infer<typeof direction>;
  value: number;
  description: string;
  account: Choice;
  category: Choice;
  date: string;
};

function localDate(now: Date): string {
  const month = String(now.getMonth() + 1).padStart(2, '0');
  const day = String(now.getDate()).padStart(2, '0');
  return `${now.getFullYear()}-${month}-${day}`;
}

function normalizeName(name: string): string {
  return name.normalize('NFD').replace(/\p{M}/gu, '').trim().toLocaleLowerCase('pt-BR');
}

function resolveChoice(choices: Choice[], query: string | undefined) {
  const exactId = choices.find(choice => choice.id === query);
  if (exactId) return { choice: exactId };

  const normalized = query && normalizeName(query);
  const matches = normalized
    ? choices.filter(choice => normalizeName(choice.name) === normalized)
    : choices;

  if (matches.length === 1) return { choice: matches[0] };
  return { options: matches.length ? matches : choices };
}

/** Owns the active preview for the local MCP process. */
export class TransactionPreviews {
  private active?: TransactionPreview;
  private request?: symbol;

  constructor(private readonly api: BankyApi) {}

  /** Return the reviewed values only while the exact preview remains active. */
  get(reference: string): TransactionPreview | undefined {
    const active = this.active;
    if (active?.reference === reference && active.expiresAt > Date.now()) return active;
  }

  /** Claim a valid preview once so later confirmations resolve through the durable record. */
  take(reference: string): TransactionPreview | undefined {
    const preview = this.get(reference);
    if (preview) this.active = undefined;
    return preview;
  }

  /** Resolve the transaction fields without writing a transaction. */
  async prepare(args: unknown) {
    this.active = undefined;
    const request = Symbol();
    this.request = request;

    const parsed = prepareInput.safeParse(args);
    if (!parsed.success) {
      const fields = [...new Set(parsed.error.issues.map(issue => issue.path[0] ?? 'arguments'))];
      const guidance = [
        ...(fields.includes('description') ? [descriptionRequirement] : []),
        ...(fields.includes('date') ? [dateRequirement] : []),
      ];
      return { status: 'invalid_input', fields, guidance };
    }
    const { direction: kind, value, description, date, account, category } = parsed.data;
    if (!kind || value === undefined || !description) {
      return {
        status: 'needs_input',
        fields: [
          ...(!kind ? ['direction'] : []),
          ...(value === undefined ? ['value'] : []),
          ...(!description ? ['description'] : []),
        ],
      };
    }
    const localTransactionDate = date ?? localDate(new Date());
    if (!date && !transactionDate.safeParse(localTransactionDate).success) {
      return { status: 'invalid_input', fields: ['date'], guidance: [dateRequirement] };
    }

    const [ownerId, accounts, categories] = await Promise.all([
      this.api.ownerId(),
      this.api.list('accounts', accountSchema),
      this.api.list('categories', categorySchema),
    ]);
    const categoriesById = new Map(
      categories.flatMap(root => [root, ...(root.subcategories ?? [])])
        .filter(item => !item.internal && item.positive === (kind === 'credit'))
        .map(({ id, name }) => [id, { id, name }]),
    );
    const selectedAccount = resolveChoice(accounts, account);
    const selectedCategory = resolveChoice([...categoriesById.values()], category);
    if (!selectedAccount.choice || !selectedCategory.choice) {
      return {
        status: 'needs_choice',
        accounts: selectedAccount.options,
        categories: selectedCategory.options,
      };
    }

    if (this.request !== request) return { status: 'superseded' };
    const now = new Date();
    const preview: TransactionPreview = {
      reference: randomUUID(),
      ownerId,
      expiresAt: now.getTime() + previewLifetimeMs,
      direction: kind,
      value,
      description,
      account: selectedAccount.choice,
      category: selectedCategory.choice,
      date: localTransactionDate,
    };
    this.active = preview;
    const { ownerId: _ownerId, expiresAt, ...display } = preview;
    return { status: 'awaiting_confirmation', ...display, expiresAt: new Date(expiresAt).toISOString() };
  }
}
