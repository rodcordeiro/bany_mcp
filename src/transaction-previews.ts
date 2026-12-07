import { randomUUID } from 'node:crypto';

import { z } from 'zod';

import { accountSchema, categorySchema, type BankyApi } from './banky-api.js';

const previewLifetimeMs = 10 * 60 * 1000;
const direction = z.enum(['credit', 'debit', 'transfer']);
const nonempty = z.string().trim().min(1);
const earliestTransactionDate = '1970-01-02';
const latestTransactionDate = '2038-01-19';
const descriptionRequirement = 'Use a description between 1 and 255 characters.';
const distinctAccountsRequirement = 'Choose distinct origin and destination accounts.';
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
  origin: nonempty.optional(),
  destiny: nonempty.optional(),
  date: transactionDate.optional(),
});

export const prepareTransactionTool = {
  name: 'transactions_prepare',
  description: 'Prepare a credit, debit, or transfer between accounts of the same Banky owner. Use account and category for credits or debits, and origin and destiny for transfers. Treat payments to third parties as debits and receipts from third parties as credits. Display the complete preview and ask for explicit confirmation before requesting a write. This tool does not record a transaction.',
  inputSchema: z.toJSONSchema(prepareInput, { target: 'draft-7' }),
  annotations: { readOnlyHint: true, openWorldHint: true },
};

type PreviewDetails = {
  ownerId: string;
  value: number;
  description: string;
  date: string;
};

type ReviewablePreview = PreviewDetails & ({
  direction: 'credit' | 'debit';
  account: Choice;
  category: Choice;
} | {
  direction: 'transfer';
  origin: Choice;
  destiny: Choice;
});

export type TransactionPreview = ReviewablePreview & {
  reference: string;
  expiresAt: number;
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
    const { direction: kind, value, description, date, account, category, origin, destiny } = parsed.data;
    if (kind === 'transfer') {
      return this.prepareTransfer(request, parsed.data);
    }
    if (kind && (origin || destiny)) {
      return {
        status: 'invalid_input',
        fields: [...(origin ? ['origin'] : []), ...(destiny ? ['destiny'] : [])],
        guidance: ['Origin and destiny are only used for transfers.'],
      };
    }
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

    return this.publish(request, {
      ownerId,
      direction: kind,
      value,
      description,
      account: selectedAccount.choice,
      category: selectedCategory.choice,
      date: localTransactionDate,
    });
  }

  /** Resolve the two account sides without querying categories or writing. */
  private async prepareTransfer(request: symbol, input: z.infer<typeof prepareInput>) {
    const { value, description, date, account, category, origin, destiny } = input;
    if (account || category) {
      return {
        status: 'invalid_input',
        fields: [...(account ? ['account'] : []), ...(category ? ['category'] : [])],
        guidance: ['Use origin and destiny for a transfer. The Banky API applies the configured categories.'],
      };
    }
    if (!origin || !destiny || value === undefined) {
      return {
        status: 'needs_input',
        fields: [...(!origin ? ['origin'] : []), ...(!destiny ? ['destiny'] : []), ...(value === undefined ? ['value'] : [])],
      };
    }
    const transferDate = date ?? localDate(new Date());
    if (!transactionDate.safeParse(transferDate).success) {
      return { status: 'invalid_input', fields: ['date'], guidance: [dateRequirement] };
    }

    const [ownerId, accounts] = await Promise.all([
      this.api.ownerId(),
      this.api.list('accounts', accountSchema),
    ]);
    if (this.request !== request) return { status: 'superseded' };

    const source = resolveChoice(accounts, origin);
    const destination = resolveChoice(accounts, destiny);
    if (!source.choice || !destination.choice) {
      return {
        status: 'needs_choice',
        ...(source.options && { originOptions: source.options }),
        ...(destination.options && { destinyOptions: destination.options }),
      };
    }
    if (source.choice.id === destination.choice.id) {
      return { status: 'invalid_input', fields: ['origin', 'destiny'], guidance: [distinctAccountsRequirement] };
    }

    const suggestion = `Transferência de ${source.choice.name} para ${destination.choice.name}`;
    return this.publish(request, {
      ownerId,
      direction: 'transfer',
      value,
      description: description ?? Array.from(suggestion).slice(0, 255).join(''),
      origin: source.choice,
      destiny: destination.choice,
      date: transferDate,
    });
  }

  /** Activate only the latest preparation, with a fresh confirmation reference. */
  private publish(request: symbol, details: ReviewablePreview) {
    if (this.request !== request) return { status: 'superseded' };
    const preview: TransactionPreview = {
      ...details,
      reference: randomUUID(),
      expiresAt: Date.now() + previewLifetimeMs,
    };
    this.active = preview;
    const { ownerId: _ownerId, expiresAt, ...display } = preview;
    return { status: 'awaiting_confirmation', ...display, expiresAt: new Date(expiresAt).toISOString() };
  }
}
