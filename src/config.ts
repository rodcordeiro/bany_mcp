import { z } from 'zod';

const optionalSetting = (schema: z.ZodType<string>) =>
  z.preprocess(value => value === '' ? undefined : value, schema.optional());

const bankyApiUrl = z.url().refine(value => {
  if (!URL.canParse(value)) return false;
  const url = new URL(value);
  const localHost = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
  return !url.username && !url.password && !url.search && !url.hash &&
    (url.protocol === 'https:' || (url.protocol === 'http:' && localHost));
}, 'Use HTTPS or a loopback HTTP URL, with no embedded credentials, query or fragment.');

const envSchema = z.object({
  DB_HOST: z.string().min(1),
  DB_PORT: z.coerce.number().int().positive().default(3306),
  DB_USER: z.string().min(1),
  DB_PASSWORD: z.string().default(''),
  DB_NAME: z.string().min(1),
  DB_CONNECTION_LIMIT: z.coerce.number().int().positive().default(10),
  DEFAULT_OWNER_ID: z.string().optional(),
  DEFAULT_LOOKBACK_DAYS: z.coerce.number().int().min(1).max(365).default(30),
  MCP_SERVER_NAME: z.string().min(1).default('bany-mcp'),
  MCP_SERVER_VERSION: z.string().min(1).default('0.3.0'),
  BANKY_API_URL: optionalSetting(bankyApiUrl),
  BANKY_API_USERNAME: optionalSetting(z.string().trim().min(1)),
  BANKY_API_PASSWORD: optionalSetting(z.string().min(1)),
  BANKY_TRANSACTION_WRITES: z.enum(['true', 'false']).default('false').transform(value => value === 'true'),
  BANKY_OPERATION_STATE_DIR: optionalSetting(z.string().min(1)),
});

export type AppConfig = z.infer<typeof envSchema>;

export function loadConfig(): AppConfig {
  const result = envSchema.safeParse(process.env);
  if (!result.success) {
    const fields = result.error.issues.map(issue => issue.path[0]).join(', ');
    throw new Error(`Invalid environment settings: ${fields}`);
  }
  return result.data;
}
