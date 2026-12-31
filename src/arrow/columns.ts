/**
 * Tools that read and return Arrow tables without going through rows.
 *
 *   server  const orders = columnsIn(ctx, 'orders', args.orders, { price: 'number' });
 *           return columnsOut(ctx, table, { key: 'orders', content: [...] });
 *   client  const { table } = await callToolWithColumns(client, { name, arguments }, { key: 'orders' });
 *
 * When either side cannot use Arrow, the same code sends ordinary rows instead.
 */
import type { CallToolResult, Client } from '@modelcontextprotocol/client';
import { DataType, tableFromJSON, type Table } from 'apache-arrow';
import { rowsFromTable, tableFromRows } from './codec';
import { bridgeFor, COLUMNS_META, randomId, type Call, type ColumnBridge } from './bridge';
import { ArrowTransport } from './transport';

const bridges = new WeakMap<object, ColumnBridge>();
/** Lets `callToolWithColumns` find the bridge behind a transport that is not an ArrowTransport. */
export const registerBridge = (transport: object, bridge: ColumnBridge): void => { bridges.set(transport, bridge); };

type Ctx = { mcpReq: { id: string | number; _meta?: any } };
export type ColumnKind = 'number' | 'string' | 'boolean';

function kindOfColumn(type: DataType): ColumnKind | null {
  const t = DataType.isDictionary(type) ? type.dictionary : type;
  if (DataType.isInt(t) || DataType.isFloat(t)) return 'number';
  if (DataType.isUtf8(t) || DataType.isLargeUtf8(t) || DataType.isUtf8View(t)) return 'string';
  return DataType.isBool(t) ? 'boolean' : null;
}

/**
 * A tool's argument rows as a table. The SDK's input schema sees an empty list
 * when columns arrive, so `expect` is what checks them: name every column you use.
 */
export function columnsIn(ctx: Ctx, key: string, rows: unknown[], expect: Record<string, ColumnKind>): Table {
  const input = bridgeFor(ctx.mcpReq._meta)?.incoming.get(ctx.mcpReq.id)?.input;
  if (input && input.at.key !== key) throw new Error(`Expected the table in "${key}", but it came in "${input.at.key}"`);
  return checkColumns(input?.table ?? tableFromRows(rows), expect);
}

/** Throws unless `table` has every named column with the right kind of values. */
export function checkColumns(table: Table, expect: Record<string, ColumnKind>): Table {
  for (const [name, kind] of Object.entries(expect)) {
    const field = table.schema.fields.find((f) => f.name === name);
    if (!field) throw new Error(`Column "${name}" is missing`);
    if (kindOfColumn(field.type) !== kind) throw new Error(`Column "${name}" should hold ${kind} values, but it is ${field.type}`);
  }
  return table;
}

/** A tool result carrying `table`: as columns when the caller asked for them and can receive them, as rows otherwise. */
export function columnsOut(ctx: Ctx, table: Table, options: { key: string; content: CallToolResult['content']; rest?: Record<string, unknown> }) {
  const { key, content, rest } = options;
  const meta = ctx.mcpReq._meta;
  const call = meta?.[COLUMNS_META]?.result ? bridgeFor(meta)?.incoming.get(ctx.mcpReq.id) : undefined;
  if (call) call.output = { table, at: { in: 'result', key } };
  return { content, structuredContent: { ...rest, [key]: call ? [] : rowsFromTable(table) } };
}

export type ColumnCall = {
  /** Where the result keeps its rows. Leave out when only sending columns. */
  key?: string;
  /** Columns the result must have. The SDK's output schema cannot check them. */
  expect?: Record<string, ColumnKind>;
  /** A table to send as one of the arguments. */
  input?: { key: string; table: Table };
};

/**
 * Calls a tool and gives back its rows as a table. `table` is null when the
 * tool failed or returned no rows; `native` says whether columns came over the wire.
 * When `native` is true, `result` has an empty list where the rows would be.
 */
export async function callToolWithColumns(
  client: Client,
  params: { name: string; arguments?: Record<string, unknown>; _meta?: Record<string, unknown> },
  { key, input, expect = {} }: ColumnCall,
  options?: Parameters<Client['callTool']>[1],
): Promise<{ result: CallToolResult; table: Table | null; native: boolean }> {
  const transport = client.transport;
  const bridge = transport instanceof ArrowTransport ? transport.bridge : transport && bridges.get(transport);
  if (!bridge) {
    const args = input ? { ...params.arguments, [input.key]: rowsFromTable(input.table) } : params.arguments;
    const result = await client.callTool({ ...params, arguments: args }, options) as CallToolResult;
    const table = tableIn(result, key);
    return { result, table: table && checkColumns(table, expect), native: false };
  }
  const ref = randomId();
  const call: Call = { want: key, input: input && { table: input.table, at: { in: 'arguments', key: input.key } } };
  bridge.outgoing.set(ref, call);
  try {
    const args = input ? { ...params.arguments, [input.key]: [] } : params.arguments;
    const request = { ...params, arguments: args, _meta: { ...params._meta, [COLUMNS_META]: { ref, result: key !== undefined } } };
    const result = await client.callTool(request, options) as CallToolResult;
    const table = call.output?.table ?? tableIn(result, key);
    return { result, table: table && checkColumns(table, expect), native: call.output !== undefined };
  } finally {
    bridge.outgoing.delete(ref);
  }
}

export function tableIn(result: CallToolResult, key?: string): Table | null {
  const rows = key === undefined ? undefined : (result.structuredContent as any)?.[key];
  if (!Array.isArray(rows) || !rows.length) return null;
  try {
    return tableFromRows(rows);
  } catch { // nested or uneven rows: let Arrow work out the types as best it can
    return tableFromJSON(rows);
  }
}
