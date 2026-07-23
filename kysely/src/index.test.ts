import { afterAll, beforeAll, describe, expect, test } from "@jest/globals";
import { PlanKind } from "@cerbos/core";
import type { PlanExpressionOperand, PlanResourcesResponse } from "@cerbos/core";
import { PGlite } from "@electric-sql/pglite";
import {
  CompiledQuery,
  Kysely,
  PostgresAdapter,
  PostgresIntrospector,
  PostgresQueryCompiler,
  sql,
} from "kysely";
import type {
  DatabaseConnection,
  Dialect,
  Driver,
  QueryResult,
} from "kysely";
import { queryPlanToKysely } from ".";
import type { KyselyFilter, MapperEntry } from ".";

// Minimal Kysely dialect over the in-process PGlite Postgres so the suite can
// exercise real Postgres semantics (arrays, ~, unnest) without a server.
class PGliteConnection implements DatabaseConnection {
  constructor(private readonly client: PGlite) {}

  async executeQuery<R>(compiledQuery: CompiledQuery): Promise<QueryResult<R>> {
    const result = await this.client.query<R>(compiledQuery.sql, [
      ...compiledQuery.parameters,
    ]);
    return {
      rows: result.rows,
      numAffectedRows: BigInt(result.affectedRows ?? 0),
    };
  }

  // eslint-disable-next-line require-yield
  async *streamQuery(): AsyncIterableIterator<QueryResult<never>> {
    throw new Error("PGlite test dialect does not support streaming");
  }
}

const pgliteDialect = (client: PGlite): Dialect => ({
  createAdapter: () => new PostgresAdapter(),
  createDriver: (): Driver => ({
    init: async () => {},
    acquireConnection: async () => new PGliteConnection(client),
    beginTransaction: async (connection) => {
      await connection.executeQuery(CompiledQuery.raw("begin"));
    },
    commitTransaction: async (connection) => {
      await connection.executeQuery(CompiledQuery.raw("commit"));
    },
    rollbackTransaction: async (connection) => {
      await connection.executeQuery(CompiledQuery.raw("rollback"));
    },
    releaseConnection: async () => {},
    destroy: async () => {
      await client.close();
    },
  }),
  createIntrospector: (db) => new PostgresIntrospector(db),
  createQueryCompiler: () => new PostgresQueryCompiler(),
});

const basePlan = {
  requestId: "test",
  cerbosCallId: "test",
  metadata: undefined,
  validationErrors: [],
};

const conditional = (condition: PlanExpressionOperand): PlanResourcesResponse =>
  ({
    ...basePlan,
    kind: PlanKind.CONDITIONAL,
    condition,
  }) as PlanResourcesResponse;

// eslint-disable-next-line @typescript-eslint/no-explicit-any
let db: Kysely<any>;

beforeAll(async () => {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  db = new Kysely<any>({ dialect: pgliteDialect(new PGlite()) });

  await sql`
    create table resources (
      id text primary key,
      a_string text not null,
      a_numeric_string text not null,
      a_number integer not null,
      a_bool boolean not null,
      a_optional_string text,
      owned_by text[] not null default '{}',
      group_ids text[] not null default '{}'
    )
  `.execute(db);

  await sql`
    insert into resources
      (id, a_string, a_numeric_string, a_number, a_bool, a_optional_string, owned_by, group_ids)
    values
      ('r1', 'string', '1', 1, true, null, '{user1}', '{p1,p2}'),
      ('r2', 'amIAString?', '2', 2, false, 'string', '{user1,user2}', '{p2}'),
      ('r3', 'anotherString', '3', 3, false, null, '{user2}', '{}')
  `.execute(db);
});

afterAll(async () => {
  await db.destroy();
});

const idsFor = async (filter: KyselyFilter): Promise<string[]> => {
  const rows = await db
    .selectFrom("resources")
    .select("id")
    .where(filter)
    .orderBy("id")
    .execute();
  return rows.map((row: { id: string }) => row.id);
};

const scalarMapper: Record<string, MapperEntry> = {
  "request.resource.attr.id": "id",
  "request.resource.attr.aString": "a_string",
  "request.resource.attr.aNumericString": "a_numeric_string",
  "request.resource.attr.aNumber": { column: "a_number" },
  "request.resource.attr.aBool": "a_bool",
  "request.resource.attr.aOptionalString": "a_optional_string",
};

const filterFor = (condition: PlanExpressionOperand): KyselyFilter => {
  const result = queryPlanToKysely({
    queryPlan: conditional(condition),
    mapper: scalarMapper,
  });
  if (result.kind !== PlanKind.CONDITIONAL) {
    throw new Error("Expected CONDITIONAL result");
  }
  return result.filter;
};

const cmp = (
  operator: string,
  name: string,
  value: unknown
): PlanExpressionOperand => ({
  operator,
  operands: [{ name }, { value }],
}) as PlanExpressionOperand;

describe("plan kinds", () => {
  test("passes through ALWAYS_ALLOWED / ALWAYS_DENIED", () => {
    for (const kind of [
      PlanKind.ALWAYS_ALLOWED,
      PlanKind.ALWAYS_DENIED,
    ] as const) {
      const result = queryPlanToKysely({
        queryPlan: { ...basePlan, kind } as PlanResourcesResponse,
        mapper: {},
      });
      expect(result.kind).toBe(kind);
    }
  });
});

describe("scalar comparisons", () => {
  test.each<[string, string, unknown, string[]]>([
    ["eq", "request.resource.attr.aString", "string", ["r1"]],
    ["ne", "request.resource.attr.aString", "string", ["r2", "r3"]],
    ["eq", "request.resource.attr.aBool", true, ["r1"]],
    ["eq", "request.resource.attr.aOptionalString", null, ["r1", "r3"]],
    ["ne", "request.resource.attr.aOptionalString", null, ["r2"]],
    ["lt", "request.resource.attr.aNumber", 2, ["r1"]],
    ["le", "request.resource.attr.aNumber", 2, ["r1", "r2"]],
    ["gt", "request.resource.attr.aNumber", 2, ["r3"]],
    ["ge", "request.resource.attr.aNumber", 2, ["r2", "r3"]],
    [
      "in",
      "request.resource.attr.aString",
      ["string", "anotherString"],
      ["r1", "r3"],
    ],
    ["contains", "request.resource.attr.aString", "str", ["r1"]],
    ["startsWith", "request.resource.attr.aString", "str", ["r1"]],
    ["endsWith", "request.resource.attr.aString", "ing", ["r1", "r3"]],
    ["isSet", "request.resource.attr.aOptionalString", true, ["r2"]],
    ["isSet", "request.resource.attr.aOptionalString", false, ["r1", "r3"]],
  ])("%s %s %p -> %p", async (operator, name, value, expected) => {
    await expect(idsFor(filterFor(cmp(operator, name, value)))).resolves.toEqual(
      expected
    );
  });

  test("empty 'in' list matches nothing", async () => {
    await expect(
      idsFor(filterFor(cmp("in", "request.resource.attr.aString", [])))
    ).resolves.toEqual([]);
  });

  test("escapes LIKE wildcards in contains", async () => {
    await expect(
      idsFor(filterFor(cmp("contains", "request.resource.attr.aString", "%")))
    ).resolves.toEqual([]);
  });

  test("matches renders a Postgres regex comparison", async () => {
    await expect(
      idsFor(filterFor(cmp("matches", "request.resource.attr.aString", "^str.*")))
    ).resolves.toEqual(["r1"]);
  });
});

describe("logical operators", () => {
  test("and", async () => {
    await expect(
      idsFor(
        filterFor({
          operator: "and",
          operands: [
            cmp("eq", "request.resource.attr.aBool", true),
            cmp("eq", "request.resource.attr.aNumber", 1),
          ],
        })
      )
    ).resolves.toEqual(["r1"]);
  });

  test("or", async () => {
    await expect(
      idsFor(
        filterFor({
          operator: "or",
          operands: [
            cmp("eq", "request.resource.attr.aString", "string"),
            cmp("eq", "request.resource.attr.aNumber", 3),
          ],
        })
      )
    ).resolves.toEqual(["r1", "r3"]);
  });

  test("not", async () => {
    await expect(
      idsFor(
        filterFor({
          operator: "not",
          operands: [cmp("eq", "request.resource.attr.aBool", true)],
        })
      )
    ).resolves.toEqual(["r2", "r3"]);
  });
});

describe("mapper variants", () => {
  test("function mappers resolve references", async () => {
    const result = queryPlanToKysely({
      queryPlan: conditional(cmp("eq", "request.resource.attr.aString", "string")),
      mapper: (reference) => scalarMapper[reference],
    });
    if (result.kind !== PlanKind.CONDITIONAL) {
      throw new Error("Expected CONDITIONAL result");
    }
    await expect(idsFor(result.filter)).resolves.toEqual(["r1"]);
  });

  test("custom transforms take over rendering", async () => {
    const result = queryPlanToKysely({
      queryPlan: conditional(cmp("eq", "request.resource.attr.aString", "STRING")),
      mapper: {
        "request.resource.attr.aString": ({ value }) =>
          sql`lower(${sql.ref("a_string")}) = lower(${value})`,
      },
    });
    if (result.kind !== PlanKind.CONDITIONAL) {
      throw new Error("Expected CONDITIONAL result");
    }
    await expect(idsFor(result.filter)).resolves.toEqual(["r1"]);
  });

  test("throws when a mapping is missing", () => {
    expect(() =>
      queryPlanToKysely({
        queryPlan: conditional(cmp("eq", "request.resource.attr.unknown", 1)),
        mapper: {},
      })
    ).toThrow("No mapping found for reference: request.resource.attr.unknown");
  });
});
