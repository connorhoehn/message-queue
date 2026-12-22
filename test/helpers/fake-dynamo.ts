import type { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';

type Item = Record<string, unknown> & { pk: string; sk: string };
type Input = Record<string, any>;

/**
 * Enough of DynamoDB's document API, in memory, to run the stores without a
 * server: keys, conditions, transactions, page limits. A query page is cut at
 * `pageBytes` read before the filter, like the real 1 MB limit.
 */
export class FakeDynamo {
  readonly rows = new Map<string, Item>();
  /** Runs before each command; throw to inject a failure. */
  before?: (name: string, input: Input) => void | Promise<void>;
  constructor(private readonly pageBytes = 1024 * 1024) {}

  get client(): DynamoDBDocumentClient {
    return this as unknown as DynamoDBDocumentClient;
  }

  async send(command: { constructor: { name: string }; input: object }): Promise<any> {
    const name = command.constructor.name;
    const input = command.input as Input;
    await this.before?.(name, input);
    switch (name) {
      case 'GetCommand':
        return { Item: clone(this.rows.get(key(input.Key))) };
      case 'PutCommand':
        return this.write({ Put: input });
      case 'DeleteCommand':
        return this.write({ Delete: input });
      case 'BatchWriteCommand':
        for (const requests of Object.values<any[]>(input.RequestItems))
          for (const { PutRequest, DeleteRequest } of requests)
            this.write(PutRequest ? { Put: PutRequest } : { Delete: DeleteRequest });
        return {};
      case 'TransactWriteCommand': {
        const reasons = input.TransactItems.map((write: Input) => {
          const op = Object.values(write)[0];
          const met = holds(op.ConditionExpression, this.rows.get(key(op.Key ?? op.Item)), op);
          return { Code: met ? 'None' : 'ConditionalCheckFailed' };
        });
        if (reasons.some((reason: { Code: string }) => reason.Code !== 'None'))
          throw Object.assign(new Error('cancelled'), {
            name: 'TransactionCanceledException',
            CancellationReasons: reasons,
          });
        for (const write of input.TransactItems) this.write(write);
        return {};
      }
      case 'QueryCommand':
      case 'ScanCommand':
        return this.page(input);
      default:
        throw new Error(`FakeDynamo does not support ${name}`);
    }
  }

  private write(write: Input): object {
    if (write.Put) this.rows.set(key(write.Put.Item), clone(write.Put.Item));
    if (write.Delete) this.rows.delete(key(write.Delete.Key));
    if (write.Update) {
      const op = write.Update;
      const row = this.rows.get(key(op.Key)) ?? { ...op.Key };
      for (const assignment of op.UpdateExpression.replace(/^SET /, '').split(', ')) {
        const [name, value] = assignment.split(' = ');
        row[op.ExpressionAttributeNames?.[name] ?? name] = op.ExpressionAttributeValues[value];
      }
      this.rows.set(key(op.Key), row);
    }
    return {};
  }

  private page(input: Input): object {
    const after = input.ExclusiveStartKey ? key(input.ExclusiveStartKey) : undefined;
    const matching = [...this.rows.entries()]
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .filter(([id, row]) => (after === undefined || id > after) && holds(input.KeyConditionExpression, row, input))
      .map(([, row]) => row);
    const read: Item[] = [];
    let bytes = 0;
    for (const row of matching) {
      if (read.length === input.Limit || bytes >= this.pageBytes) break;
      read.push(row);
      bytes += JSON.stringify(row).length;
    }
    const last = read.at(-1);
    return {
      Items: read.filter((row) => holds(input.FilterExpression, row, input)).map(clone),
      ...(last && read.length < matching.length ? { LastEvaluatedKey: { pk: last.pk, sk: last.sk } } : {}),
    };
  }
}

const key = ({ pk, sk }: { pk: string; sk: string }) => `${pk}\u0000${sk}`;
const clone = <T>(value: T): T => (value === undefined ? value : JSON.parse(JSON.stringify(value)));

/** Evaluate the condition subset the stores use; a missing attribute never compares true. */
function holds(expression: string | undefined, row: Item | undefined, input: Input): boolean {
  if (!expression) return true;
  const source = expression
    .replace(/(\w+) BETWEEN (:\w+) AND (:\w+)/g, '($1 >= $2 && $1 <= $3)')
    .replace(/\bAND\b/g, '&&')
    .replace(/\bOR\b/g, '||')
    .replace(/ = /g, ' === ')
    .replace(/attribute_not_exists\((\S+?)\)/g, '($1 === undefined)')
    .replace(/begins_with\((\w+), (:\w+)\)/g, '$1.startsWith($2)')
    .replace(/(?<![\w.:#$])[:#]?[A-Za-z]\w*/g, (token) => {
      if (token === 'undefined') return token;
      if (token.startsWith(':')) return `values[${JSON.stringify(token)}]`;
      return `row[${JSON.stringify(input.ExpressionAttributeNames?.[token] ?? token)}]`;
    });
  return Boolean(new Function('row', 'values', `return ${source}`)(row ?? {}, input.ExpressionAttributeValues ?? {}));
}
