import { afterAll, beforeAll, describe, expect, test } from "@jest/globals";
import { PlanKind } from "@cerbos/core";
import type {
  PlanExpressionOperand,
  PlanResourcesResponse,
  ValidationError,
  Value,
} from "@cerbos/core";
import { GRPC as Cerbos } from "@cerbos/grpc";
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
import type { KyselyFilter, MapperEntry, QueryPlanToKyselyResult } from ".";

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

const cerbos = new Cerbos("127.0.0.1:3593", { tls: false });

// eslint-disable-next-line @typescript-eslint/no-explicit-any
let db: Kysely<any>;

type NextLevel = {
  id: string;
  aBool: boolean;
  aNumber: number;
  aString: string;
};

type NestedResource = {
  id: string;
  aBool: boolean;
  aNumber: number;
  aString: string;
  aOptionalString: string | null;
  nextLevelId: string;
};

type Tag = {
  id: string;
  name: string;
};

type Label = {
  id: string;
  name: string;
};

type SubCategory = {
  id: string;
  name: string;
  labelIds: string[];
};

type Category = {
  id: string;
  name: string;
  subCategoryIds: string[];
};

type ResourceFixture = {
  id: string;
  aBool: boolean;
  aNumber: number;
  aString: string;
  aOptionalString: string | null;
  createdBy: string;
  ownedBy: string[];
  groupIds: string[];
  nestedId: string;
  tagIds: string[];
  categoryIds: string[];
};

const nextLevelFixtures: NextLevel[] = [
  { id: "nextLevel1", aBool: true, aNumber: 1, aString: "string" },
  { id: "nextLevel2", aBool: false, aNumber: 1, aString: "string" },
  { id: "nextLevel3", aBool: true, aNumber: 1, aString: "string" },
];

const nestedFixtures: NestedResource[] = [
  {
    id: "nested1",
    aBool: true,
    aNumber: 1,
    aString: "string",
    aOptionalString: null,
    nextLevelId: "nextLevel1",
  },
  {
    id: "nested2",
    aBool: false,
    aNumber: 1,
    aString: "string",
    aOptionalString: null,
    nextLevelId: "nextLevel2",
  },
  {
    id: "nested3",
    aBool: true,
    aNumber: 1,
    aString: "string",
    aOptionalString: null,
    nextLevelId: "nextLevel3",
  },
];

const tagFixtures: Tag[] = [
  { id: "tag1", name: "public" },
  { id: "tag2", name: "private" },
  { id: "tag3", name: "draft" },
];

const labelFixtures: Label[] = [
  { id: "label1", name: "important" },
  { id: "label2", name: "archived" },
  { id: "label3", name: "flagged" },
];

const subCategoryFixtures: SubCategory[] = [
  { id: "sub1", name: "finance", labelIds: ["label1", "label2"] },
  { id: "sub2", name: "tech", labelIds: ["label2", "label3"] },
];

const categoryFixtures: Category[] = [
  { id: "cat1", name: "business", subCategoryIds: ["sub1"] },
  { id: "cat2", name: "development", subCategoryIds: ["sub2"] },
];

// `createdBy`/`ownedBy` carry user-id strings (unlike the drizzle suite's
// user objects) so the id-comparison policies (`P.id in ownedBy`,
// `ownedBy[0] == ...`, `hasIntersection([...], ownedBy)`) evaluate truthfully
// against the PDP and can be modelled as a scalar column + a native text[]
// array column.
const resourceFixtures: ResourceFixture[] = [
  {
    id: "resource1",
    aBool: true,
    aNumber: 1,
    aString: "string",
    aOptionalString: "optionalString",
    createdBy: "user1",
    ownedBy: ["user1"],
    groupIds: ["p1", "p2"],
    nestedId: "nested1",
    tagIds: ["tag1"],
    categoryIds: ["cat1"],
  },
  {
    id: "resource2",
    aBool: false,
    aNumber: 2,
    aString: "string2",
    aOptionalString: null,
    createdBy: "user2",
    ownedBy: ["user2"],
    groupIds: ["p2"],
    nestedId: "nested3",
    tagIds: ["tag2"],
    categoryIds: ["cat2"],
  },
  {
    id: "resource3",
    aBool: false,
    aNumber: 3,
    aString: "string3",
    aOptionalString: null,
    createdBy: "user1",
    ownedBy: ["user1", "user2"],
    groupIds: [],
    nestedId: "nested3",
    tagIds: ["tag1", "tag3"],
    categoryIds: ["cat1", "cat2"],
  },
];

const nextLevelMap = new Map(nextLevelFixtures.map((nl) => [nl.id, nl]));
const nestedMap = new Map(nestedFixtures.map((nested) => [nested.id, nested]));
const tagMap = new Map(tagFixtures.map((tag) => [tag.id, tag]));
const labelMap = new Map(labelFixtures.map((label) => [label.id, label]));
const subCategoryMap = new Map(subCategoryFixtures.map((sub) => [sub.id, sub]));
const categoryMap = new Map(categoryFixtures.map((cat) => [cat.id, cat]));

const resourceAttributes = resourceFixtures.map((resource) => ({
  id: resource.id,
  aBool: resource.aBool,
  aNumber: resource.aNumber,
  aString: resource.aString,
  aOptionalString: resource.aOptionalString,
  createdBy: resource.createdBy,
  ownedBy: [...resource.ownedBy],
  groupIds: [...resource.groupIds],
  nested: {
    ...nestedMap.get(resource.nestedId)!,
    nextlevel: {
      ...nextLevelMap.get(nestedMap.get(resource.nestedId)!.nextLevelId)!,
    },
  },
  tags: resource.tagIds.map((tagId) => ({ ...tagMap.get(tagId)! })),
  categories: resource.categoryIds.map((categoryId) => {
    const category = categoryMap.get(categoryId)!;
    return {
      id: category.id,
      name: category.name,
      subCategories: category.subCategoryIds.map((subId) => {
        const sub = subCategoryMap.get(subId)!;
        return {
          id: sub.id,
          name: sub.name,
          labels: sub.labelIds.map((labelId) => ({ ...labelMap.get(labelId)! })),
        };
      }),
    };
  }),
}));

const allResourceIds = resourceAttributes.map((resource) => resource.id).sort();

const expectedCache = new Map<string, Promise<string[]>>();

const allowedResourceIds = (action: string): Promise<string[]> => {
  let cached = expectedCache.get(action);
  if (!cached) {
    cached = (async () => {
      const response = await cerbos.checkResources({
        principal: { id: "user1", roles: ["USER"] },
        resources: resourceAttributes.map((resource) => ({
          resource: {
            kind: "resource",
            id: resource.id,
            attr: resource,
          },
          actions: [action],
        })),
      });

      return response.results
        .filter((result) => result.isAllowed(action) === true)
        .map((result) => result.resource.id)
        .sort();
    })();
    expectedCache.set(action, cached);
  }
  return cached;
};

const oneTagField = (field: string): MapperEntry => ({
  relation: {
    type: "one",
    table: "tags",
    sourceColumn: "resource_tags.tag_id",
    targetColumn: "tags.id",
    field,
    ...(field === "tags.id" ? { fields: { name: "tags.name" } } : {}),
  },
});

const labelFields: MapperEntry = {
  relation: {
    type: "many",
    table: "sub_category_labels",
    sourceColumn: "category_sub_categories.sub_category_id",
    targetColumn: "sub_category_labels.sub_category_id",
    field: "sub_category_labels.label_id",
    fields: {
      id: {
        relation: {
          type: "one",
          table: "labels",
          sourceColumn: "sub_category_labels.label_id",
          targetColumn: "labels.id",
          field: "labels.id",
          fields: { name: "labels.name" },
        },
      },
      name: {
        relation: {
          type: "one",
          table: "labels",
          sourceColumn: "sub_category_labels.label_id",
          targetColumn: "labels.id",
          field: "labels.name",
        },
      },
    },
  },
};

const subCategoriesRelation = (sourceColumn: string): MapperEntry => ({
  relation: {
    type: "many",
    table: "category_sub_categories",
    sourceColumn,
    targetColumn: "category_sub_categories.category_id",
    field: "category_sub_categories.sub_category_id",
    fields: {
      id: {
        relation: {
          type: "one",
          table: "sub_categories",
          sourceColumn: "category_sub_categories.sub_category_id",
          targetColumn: "sub_categories.id",
          field: "sub_categories.id",
          fields: { name: "sub_categories.name" },
        },
      },
      name: {
        relation: {
          type: "one",
          table: "sub_categories",
          sourceColumn: "category_sub_categories.sub_category_id",
          targetColumn: "sub_categories.id",
          field: "sub_categories.name",
        },
      },
      labels: labelFields,
    },
  },
});

const mapper: Record<string, MapperEntry> = {
  "request.resource.attr.id": "resources.id",
  "request.resource.attr.aString": "resources.a_string",
  "request.resource.attr.aNumber": "resources.a_number",
  "request.resource.attr.aBool": "resources.a_bool",
  "request.resource.attr.aOptionalString": "resources.a_optional_string",
  "request.resource.attr.createdBy": "resources.creator_id",
  "request.resource.attr.ownedBy": {
    column: "resources.owned_by",
    array: true,
  },
  "request.resource.attr.groupIds": {
    column: "resources.group_ids",
    array: true,
  },
  "request.resource.attr.nested": {
    relation: {
      type: "one",
      table: "nested_resources",
      sourceColumn: "resources.nested_resource_id",
      targetColumn: "nested_resources.id",
      field: "nested_resources.id",
      fields: {
        id: "nested_resources.id",
        aString: "nested_resources.a_string",
        aNumber: "nested_resources.a_number",
        aBool: "nested_resources.a_bool",
        aOptionalString: "nested_resources.a_optional_string",
        nextlevel: {
          relation: {
            type: "one",
            table: "next_level_nested_resources",
            sourceColumn: "nested_resources.next_level_id",
            targetColumn: "next_level_nested_resources.id",
            field: "next_level_nested_resources.id",
            fields: {
              id: "next_level_nested_resources.id",
              aString: "next_level_nested_resources.a_string",
              aNumber: "next_level_nested_resources.a_number",
              aBool: "next_level_nested_resources.a_bool",
            },
          },
        },
      },
    },
  },
  "request.resource.attr.tags": {
    relation: {
      type: "many",
      table: "resource_tags",
      sourceColumn: "resources.id",
      targetColumn: "resource_tags.resource_id",
      field: "resource_tags.tag_id",
      fields: {
        id: oneTagField("tags.id"),
        name: oneTagField("tags.name"),
      },
    },
  },
  "request.resource.attr.categories": {
    relation: {
      type: "many",
      table: "resource_categories",
      sourceColumn: "resources.id",
      targetColumn: "resource_categories.resource_id",
      field: "resource_categories.category_id",
      fields: {
        id: {
          relation: {
            type: "one",
            table: "categories",
            sourceColumn: "resource_categories.category_id",
            targetColumn: "categories.id",
            field: "categories.id",
            fields: { name: "categories.name" },
          },
        },
        name: {
          relation: {
            type: "one",
            table: "categories",
            sourceColumn: "resource_categories.category_id",
            targetColumn: "categories.id",
            field: "categories.name",
            fields: {
              subCategories: subCategoriesRelation("categories.id"),
            },
          },
        },
        subCategories: subCategoriesRelation("resource_categories.category_id"),
      },
    },
  },
};

const basePlanFields = {
  cerbosCallId: "call-id",
  requestId: "req-id",
  validationErrors: [] as ValidationError[],
  metadata: undefined as PlanResourcesResponse["metadata"],
};

const buildPlan = (condition: PlanExpressionOperand): PlanResourcesResponse => ({
  ...basePlanFields,
  kind: PlanKind.CONDITIONAL,
  condition,
});

const ensureFilter = (result: QueryPlanToKyselyResult): KyselyFilter => {
  if (result.kind !== PlanKind.CONDITIONAL) {
    throw new Error(`Expected conditional plan, received ${result.kind}`);
  }
  return result.filter;
};

const selectIds = async (filter: KyselyFilter): Promise<string[]> => {
  const rows = await db
    .selectFrom("resources")
    .select("resources.id")
    .where(filter)
    .execute();
  return rows.map((row: { id: string }) => row.id).sort();
};

const compiledSql = (filter: KyselyFilter): string =>
  db.selectFrom("resources").selectAll().where(filter).compile().sql;

const filterFor = (condition: PlanExpressionOperand): KyselyFilter =>
  ensureFilter(queryPlanToKysely({ queryPlan: buildPlan(condition), mapper }));

const cmp = (
  operator: string,
  name: string,
  value: unknown
): PlanExpressionOperand =>
  ({
    operator,
    operands: [{ name }, { value }],
  }) as PlanExpressionOperand;

const lambda = (
  body: PlanExpressionOperand,
  variable: string
): PlanExpressionOperand =>
  ({
    operator: "lambda",
    operands: [body, { name: variable }],
  }) as PlanExpressionOperand;

const macro = (
  operator: string,
  collection: string,
  body: PlanExpressionOperand,
  variable: string
): PlanExpressionOperand =>
  ({
    operator,
    operands: [{ name: collection }, lambda(body, variable)],
  }) as PlanExpressionOperand;

const pgTextArray = (values: string[]): string => `{${values.join(",")}}`;

beforeAll(async () => {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  db = new Kysely<any>({ dialect: pgliteDialect(new PGlite()) });

  await sql`
    create table next_level_nested_resources (
      id text primary key,
      a_string text not null,
      a_number integer not null,
      a_bool boolean not null
    )
  `.execute(db);
  await sql`
    create table nested_resources (
      id text primary key,
      a_string text not null,
      a_number integer not null,
      a_bool boolean not null,
      a_optional_string text,
      next_level_id text not null
    )
  `.execute(db);
  await sql`
    create table resources (
      id text primary key,
      a_string text not null,
      a_number integer not null,
      a_bool boolean not null,
      a_optional_string text,
      creator_id text not null,
      nested_resource_id text not null,
      owned_by text[] not null default '{}',
      group_ids text[] not null default '{}'
    )
  `.execute(db);
  await sql`create table tags (id text primary key, name text not null)`.execute(
    db
  );
  await sql`
    create table resource_tags (resource_id text not null, tag_id text not null)
  `.execute(db);
  await sql`
    create table categories (id text primary key, name text not null)
  `.execute(db);
  await sql`
    create table resource_categories (resource_id text not null, category_id text not null)
  `.execute(db);
  await sql`
    create table sub_categories (id text primary key, name text not null)
  `.execute(db);
  await sql`
    create table category_sub_categories (category_id text not null, sub_category_id text not null)
  `.execute(db);
  await sql`create table labels (id text primary key, name text not null)`.execute(
    db
  );
  await sql`
    create table sub_category_labels (sub_category_id text not null, label_id text not null)
  `.execute(db);

  for (const nl of nextLevelFixtures) {
    await sql`
      insert into next_level_nested_resources (id, a_string, a_number, a_bool)
      values (${nl.id}, ${nl.aString}, ${nl.aNumber}, ${nl.aBool})
    `.execute(db);
  }
  for (const nested of nestedFixtures) {
    await sql`
      insert into nested_resources (id, a_string, a_number, a_bool, a_optional_string, next_level_id)
      values (${nested.id}, ${nested.aString}, ${nested.aNumber}, ${nested.aBool}, ${nested.aOptionalString}, ${nested.nextLevelId})
    `.execute(db);
  }
  for (const resource of resourceFixtures) {
    await sql`
      insert into resources
        (id, a_string, a_number, a_bool, a_optional_string, creator_id, nested_resource_id, owned_by, group_ids)
      values (
        ${resource.id}, ${resource.aString}, ${resource.aNumber}, ${resource.aBool},
        ${resource.aOptionalString}, ${resource.createdBy}, ${resource.nestedId},
        ${pgTextArray(resource.ownedBy)}::text[], ${pgTextArray(resource.groupIds)}::text[]
      )
    `.execute(db);
  }
  for (const tag of tagFixtures) {
    await sql`insert into tags (id, name) values (${tag.id}, ${tag.name})`.execute(
      db
    );
  }
  for (const label of labelFixtures) {
    await sql`insert into labels (id, name) values (${label.id}, ${label.name})`.execute(
      db
    );
  }
  for (const sub of subCategoryFixtures) {
    await sql`insert into sub_categories (id, name) values (${sub.id}, ${sub.name})`.execute(
      db
    );
    for (const labelId of sub.labelIds) {
      await sql`
        insert into sub_category_labels (sub_category_id, label_id)
        values (${sub.id}, ${labelId})
      `.execute(db);
    }
  }
  for (const category of categoryFixtures) {
    await sql`insert into categories (id, name) values (${category.id}, ${category.name})`.execute(
      db
    );
    for (const subId of category.subCategoryIds) {
      await sql`
        insert into category_sub_categories (category_id, sub_category_id)
        values (${category.id}, ${subId})
      `.execute(db);
    }
  }
  for (const resource of resourceFixtures) {
    for (const tagId of resource.tagIds) {
      await sql`
        insert into resource_tags (resource_id, tag_id)
        values (${resource.id}, ${tagId})
      `.execute(db);
    }
    for (const categoryId of resource.categoryIds) {
      await sql`
        insert into resource_categories (resource_id, category_id)
        values (${resource.id}, ${categoryId})
      `.execute(db);
    }
  }
});

afterAll(async () => {
  cerbos.close();
  await db.destroy();
});

describe("scalar comparisons", () => {
  test.each<[string, string, unknown, string[]]>([
    ["eq", "request.resource.attr.aString", "string", ["resource1"]],
    ["ne", "request.resource.attr.aString", "string", ["resource2", "resource3"]],
    ["eq", "request.resource.attr.aBool", true, ["resource1"]],
    [
      "eq",
      "request.resource.attr.aOptionalString",
      null,
      ["resource2", "resource3"],
    ],
    ["ne", "request.resource.attr.aOptionalString", null, ["resource1"]],
    ["lt", "request.resource.attr.aNumber", 2, ["resource1"]],
    ["le", "request.resource.attr.aNumber", 2, ["resource1", "resource2"]],
    ["gt", "request.resource.attr.aNumber", 2, ["resource3"]],
    ["ge", "request.resource.attr.aNumber", 2, ["resource2", "resource3"]],
    [
      "in",
      "request.resource.attr.aString",
      ["string", "string3"],
      ["resource1", "resource3"],
    ],
    ["contains", "request.resource.attr.aString", "ing2", ["resource2"]],
    [
      "startsWith",
      "request.resource.attr.aString",
      "str",
      ["resource1", "resource2", "resource3"],
    ],
    ["endsWith", "request.resource.attr.aString", "2", ["resource2"]],
    ["isSet", "request.resource.attr.aOptionalString", true, ["resource1"]],
    [
      "isSet",
      "request.resource.attr.aOptionalString",
      false,
      ["resource2", "resource3"],
    ],
  ])("%s %s %p", async (operator, name, value, expected) => {
    await expect(selectIds(filterFor(cmp(operator, name, value)))).resolves.toEqual(
      expected
    );
  });

  test("empty 'in' list matches nothing", async () => {
    await expect(
      selectIds(filterFor(cmp("in", "request.resource.attr.aString", [])))
    ).resolves.toEqual([]);
  });

  test("escapes LIKE wildcards", async () => {
    await expect(
      selectIds(filterFor(cmp("contains", "request.resource.attr.aString", "%")))
    ).resolves.toEqual([]);
  });

  test("matches renders a Postgres regex comparison", async () => {
    await expect(
      selectIds(filterFor(cmp("matches", "request.resource.attr.aString", "ing$")))
    ).resolves.toEqual(["resource1"]);
  });

  test("logical operators combine conditions", async () => {
    await expect(
      selectIds(
        filterFor({
          operator: "or",
          operands: [
            {
              operator: "and",
              operands: [
                cmp("eq", "request.resource.attr.aBool", true),
                cmp("eq", "request.resource.attr.aNumber", 1),
              ],
            },
            {
              operator: "not",
              operands: [cmp("le", "request.resource.attr.aNumber", 2)],
            },
          ],
        })
      )
    ).resolves.toEqual(["resource1", "resource3"]);
  });
});

describe("expression-valued operands", () => {
  const arith = (
    operator: string,
    comparison: string,
    threshold: number
  ): PlanExpressionOperand =>
    ({
      operator: comparison,
      operands: [
        {
          operator,
          operands: [{ name: "request.resource.attr.aNumber" }, { value: 1 }],
        },
        { value: threshold },
      ],
    }) as PlanExpressionOperand;

  test.each<[PlanExpressionOperand, string[]]>([
    [arith("add", "gt", 3), ["resource3"]],
    [arith("sub", "lt", 1), ["resource1"]],
    [arith("mult", "ge", 2), ["resource2", "resource3"]],
    [arith("div", "ge", 2), ["resource2", "resource3"]],
    [
      {
        operator: "eq",
        operands: [
          {
            operator: "mod",
            operands: [{ name: "request.resource.attr.aNumber" }, { value: 2 }],
          },
          { value: 0 },
        ],
      } as PlanExpressionOperand,
      ["resource2"],
    ],
    [
      {
        operator: "gt",
        operands: [
          {
            operator: "double",
            operands: [{ name: "request.resource.attr.aNumber" }],
          },
          { value: 1.5 },
        ],
      } as PlanExpressionOperand,
      ["resource2", "resource3"],
    ],
    [
      {
        operator: "eq",
        operands: [
          {
            operator: "string",
            operands: [{ name: "request.resource.attr.aNumber" }],
          },
          { value: "1" },
        ],
      } as PlanExpressionOperand,
      ["resource1"],
    ],
    [
      {
        operator: "gt",
        operands: [
          {
            operator: "if",
            operands: [
              { name: "request.resource.attr.aBool" },
              { name: "request.resource.attr.aNumber" },
              { value: 0 },
            ],
          },
          { value: 0 },
        ],
      } as PlanExpressionOperand,
      ["resource1"],
    ],
    [
      {
        operator: "gt",
        operands: [
          {
            operator: "size",
            operands: [{ name: "request.resource.attr.aString" }],
          },
          { value: 6 },
        ],
      } as PlanExpressionOperand,
      ["resource2", "resource3"],
    ],
  ])("case %#", async (condition, expected) => {
    await expect(selectIds(filterFor(condition))).resolves.toEqual(expected);
  });

  test("throws for field-to-field comparison without a value operand", () => {
    expect(() =>
      filterFor({
        operator: "eq",
        operands: [
          { name: "request.resource.attr.aString" },
          { name: "request.resource.attr.id" },
        ],
      })
    ).toThrow(/value operand/i);
  });
});

describe("relations", () => {
  test("exists over a relation", async () => {
    await expect(
      selectIds(
        filterFor(
          macro(
            "exists",
            "request.resource.attr.tags",
            cmp("eq", "tag.name", "public"),
            "tag"
          )
        )
      )
    ).resolves.toEqual(["resource1", "resource3"]);
  });

  test("all over a relation", async () => {
    await expect(
      selectIds(
        filterFor(
          macro(
            "all",
            "request.resource.attr.tags",
            cmp("eq", "tag.name", "public"),
            "tag"
          )
        )
      )
    ).resolves.toEqual(["resource1"]);
  });

  test("exists_one over a relation", async () => {
    await expect(
      selectIds(
        filterFor(
          macro(
            "exists_one",
            "request.resource.attr.tags",
            cmp("eq", "tag.name", "public"),
            "tag"
          )
        )
      )
    ).resolves.toEqual(["resource1", "resource3"]);
  });

  test("except over a relation", async () => {
    await expect(
      selectIds(
        filterFor(
          macro(
            "except",
            "request.resource.attr.tags",
            cmp("eq", "tag.name", "public"),
            "tag"
          )
        )
      )
    ).resolves.toEqual(["resource2", "resource3"]);
  });

  test("nested collection exists", async () => {
    await expect(
      selectIds(
        filterFor(
          macro(
            "exists",
            "request.resource.attr.categories",
            macro(
              "exists",
              "cat.subCategories",
              cmp("eq", "sub.name", "finance"),
              "sub"
            ),
            "cat"
          )
        )
      )
    ).resolves.toEqual(["resource1", "resource3"]);
  });

  test("comparison on a bare relation folds to identity semantics", async () => {
    await expect(
      selectIds(filterFor(cmp("eq", "request.resource.attr.tags", "anything")))
    ).resolves.toEqual([]);
    await expect(
      selectIds(filterFor(cmp("ne", "request.resource.attr.tags", "anything")))
    ).resolves.toEqual(allResourceIds);
  });

  test("size of a relation renders a correlated count", async () => {
    await expect(
      selectIds(
        filterFor({
          operator: "ge",
          operands: [
            {
              operator: "size",
              operands: [{ name: "request.resource.attr.tags" }],
            },
            { value: 2 },
          ],
        })
      )
    ).resolves.toEqual(["resource3"]);
  });

  test("hasIntersection over a mapped relation projection", async () => {
    await expect(
      selectIds(
        filterFor({
          operator: "hasIntersection",
          operands: [
            {
              operator: "map",
              operands: [
                { name: "request.resource.attr.tags" },
                lambda({ name: "tag.name" }, "tag"),
              ],
            },
            { value: ["public", "private"] },
          ],
        })
      )
    ).resolves.toEqual(["resource1", "resource2", "resource3"]);
  });
});

describe("postgres array columns", () => {
  test("hasIntersection renders the && overlap operator (array overlap regression)", async () => {
    const filter = filterFor({
      operator: "hasIntersection",
      operands: [
        { name: "request.resource.attr.groupIds" },
        { value: ["p1", "p3"] },
      ],
    });
    expect(compiledSql(filter)).toContain("&& array[");
    await expect(selectIds(filter)).resolves.toEqual(["resource1"]);
  });

  test("hasIntersection with an empty list matches nothing without throwing", async () => {
    for (const operands of [
      [{ name: "request.resource.attr.groupIds" }, { value: [] }],
      [{ value: [] }, { name: "request.resource.attr.groupIds" }],
    ]) {
      await expect(
        selectIds(
          filterFor({
            operator: "hasIntersection",
            operands,
          } as PlanExpressionOperand)
        )
      ).resolves.toEqual([]);
    }
  });

  test("hasIntersection accepts the literal list as the first operand", async () => {
    await expect(
      selectIds(
        filterFor({
          operator: "hasIntersection",
          operands: [
            { value: ["user1", "userX"] },
            { name: "request.resource.attr.ownedBy" },
          ],
        })
      )
    ).resolves.toEqual(["resource1", "resource3"]);
  });

  test("'in' against an array column renders ANY()", async () => {
    const filter = filterFor({
      operator: "in",
      operands: [
        { value: "user1" },
        { name: "request.resource.attr.ownedBy" },
      ],
    });
    expect(compiledSql(filter)).toContain("any(");
    await expect(selectIds(filter)).resolves.toEqual(["resource1", "resource3"]);
  });

  test("size of an array column renders cardinality()", async () => {
    await expect(
      selectIds(
        filterFor({
          operator: "ge",
          operands: [
            {
              operator: "size",
              operands: [{ name: "request.resource.attr.ownedBy" }],
            },
            { value: 2 },
          ],
        })
      )
    ).resolves.toEqual(["resource3"]);
    await expect(
      selectIds(
        filterFor({
          operator: "eq",
          operands: [
            {
              operator: "size",
              operands: [{ name: "request.resource.attr.groupIds" }],
            },
            { value: 0 },
          ],
        })
      )
    ).resolves.toEqual(["resource3"]);
  });

  test("array indexing translates 0-based CEL to 1-based Postgres", async () => {
    await expect(
      selectIds(
        filterFor({
          operator: "eq",
          operands: [
            {
              operator: "index",
              operands: [
                { name: "request.resource.attr.ownedBy" },
                { value: 0 },
              ],
            },
            { value: "user1" },
          ],
        })
      )
    ).resolves.toEqual(["resource1", "resource3"]);
  });

  test("equality against a literal list compares whole arrays", async () => {
    await expect(
      selectIds(
        filterFor(cmp("eq", "request.resource.attr.groupIds", ["p1", "p2"]))
      )
    ).resolves.toEqual(["resource1"]);
    await expect(
      selectIds(filterFor(cmp("eq", "request.resource.attr.groupIds", [])))
    ).resolves.toEqual(["resource3"]);
  });

  test("collection macros iterate via unnest()", async () => {
    await expect(
      selectIds(
        filterFor(
          macro(
            "exists",
            "request.resource.attr.ownedBy",
            cmp("eq", "o", "user2"),
            "o"
          )
        )
      )
    ).resolves.toEqual(["resource2", "resource3"]);
    await expect(
      selectIds(
        filterFor(
          macro(
            "all",
            "request.resource.attr.ownedBy",
            cmp("eq", "o", "user1"),
            "o"
          )
        )
      )
    ).resolves.toEqual(["resource1"]);
    await expect(
      selectIds(
        filterFor(
          macro(
            "exists_one",
            "request.resource.attr.ownedBy",
            cmp("eq", "o", "user1"),
            "o"
          )
        )
      )
    ).resolves.toEqual(["resource1", "resource3"]);
  });

  test("throws when a lambda drills into fields of scalar array elements", () => {
    expect(() =>
      filterFor(
        macro(
          "exists",
          "request.resource.attr.ownedBy",
          cmp("eq", "o.name", "user1"),
          "o"
        )
      )
    ).toThrow(/scalar values/);
  });
});

describe("queryPlanToKysely (live plans)", () => {
  test("returns all records for ALWAYS_ALLOWED", async () => {
    const queryPlan = await cerbos.planResources({
      principal: { id: "user1", roles: ["USER"] },
      resource: { kind: "resource" },
      action: "always-allow",
    });

    const expected = await allowedResourceIds("always-allow");
    const result = queryPlanToKysely({ queryPlan, mapper });

    expect(result).toEqual({ kind: PlanKind.ALWAYS_ALLOWED });
    expect(expected).toEqual(allResourceIds);
  });

  test("returns no records for ALWAYS_DENIED", async () => {
    const queryPlan = await cerbos.planResources({
      principal: { id: "user1", roles: ["USER"] },
      resource: { kind: "resource" },
      action: "always-deny",
    });

    const expected = await allowedResourceIds("always-deny");
    const result = queryPlanToKysely({ queryPlan, mapper });

    expect(result).toEqual({ kind: PlanKind.ALWAYS_DENIED });
    expect(expected).toEqual([]);
  });

  const conditionalActions = [
    "all",
    "all-nested",
    "and",
    "bare-bool",
    "bare-bool-negated",
    "bare-bool-nested",
    "bare-bool-nested-negated",
    "combined-and",
    "combined-not",
    "combined-or",
    "contains",
    "deep-nested-category-label",
    "deep-nested-exists",
    "deeply-nested-starts-with",
    "ends-with",
    "equal",
    "equal-deeply-nested",
    "equal-nested",
    "exists-multiple",
    "exists-nested-collection",
    "exists-one",
    "exists-single",
    "explicit-deny",
    "filter",
    "filter-deeply-nested",
    "gt",
    "gte",
    "has-intersection",
    "has-intersection-direct",
    "has-intersection-nested",
    "has-no-tag",
    "has-tag",
    "in",
    "in-number",
    "index-list",
    "is-not-set",
    "is-set",
    "is-set-nested",
    "kitchensink",
    "lt",
    "lte",
    "map-collection",
    "map-deeply-nested",
    "matches-regex",
    "nand",
    "ne",
    "nested-contains",
    "nor",
    "not-and",
    "not-contains",
    "not-gt",
    "not-lt",
    "not-or",
    "not-starts-with",
    "or",
    "or-leaf-exists",
    "outer-attr-in-lambda",
    "relation-eq-number",
    "relation-gt-number",
    "relation-gte-number",
    "relation-has-members",
    "relation-has-no-members",
    "relation-is",
    "relation-is-not",
    "relation-lt-number",
    "relation-lte-number",
    "relation-multiple-all",
    "relation-multiple-none",
    "relation-multiple-or",
    "relation-none",
    "relation-some",
    "size-count-threshold",
    "starts-with",
    "string-size",
    "empty-collection",
    "equal-bool-false",
    "value-first-intersect",
    "arith-add",
    "arith-sub",
    "arith-mult",
    "arith-div",
    "arith-mod",
    "convert-string",
    "convert-double",
    "ternary",
  ];

  test.each(conditionalActions)(
    "produces matching results for %s",
    async (action) => {
      const queryPlan = await cerbos.planResources({
        principal: { id: "user1", roles: ["USER"] },
        resource: { kind: "resource" },
        action,
      });

      const expected = await allowedResourceIds(action);
      const result = queryPlanToKysely({ queryPlan, mapper });

      if (result.kind === PlanKind.ALWAYS_ALLOWED) {
        expect(expected).toEqual(allResourceIds);
        return;
      }

      if (result.kind === PlanKind.ALWAYS_DENIED) {
        expect(expected).toEqual([]);
        return;
      }

      const ids = await selectIds(ensureFilter(result));
      expect(ids).toEqual(expected);
    }
  );

  test("supports function mappers", async () => {
    const queryPlan = await cerbos.planResources({
      principal: { id: "user1", roles: ["USER"] },
      resource: { kind: "resource" },
      action: "equal",
    });

    const mapperFn = (reference: string): MapperEntry | undefined =>
      mapper[reference];
    const result = queryPlanToKysely({ queryPlan, mapper: mapperFn });
    const expected = await allowedResourceIds("equal");
    await expect(selectIds(ensureFilter(result))).resolves.toEqual(expected);
  });

  test("supports custom transforms", async () => {
    const queryPlan = buildPlan(
      cmp("eq", "request.resource.attr.aString", "STRING2")
    );

    const result = queryPlanToKysely({
      queryPlan,
      mapper: {
        ...mapper,
        "request.resource.attr.aString": {
          transform: ({ value }) =>
            sql`lower(${sql.ref("resources.a_string")}) = ${(
              value as string
            ).toLowerCase()}`,
        },
      },
    });

    await expect(selectIds(ensureFilter(result))).resolves.toEqual(["resource2"]);
  });

  // CEL int("string") errors (deny); Postgres CAST('string' AS INTEGER)
  // likewise raises at execution. Unlike SQLite (which coerces to 0), the
  // strictness surfaces when the filter runs, not when it is built.
  test("convert-int renders a strict cast that Postgres rejects for non-numeric text", async () => {
    const queryPlan = await cerbos.planResources({
      principal: { id: "user1", roles: ["USER"] },
      resource: { kind: "resource" },
      action: "convert-int",
    });

    expect(await allowedResourceIds("convert-int")).toEqual([]);
    const result = queryPlanToKysely({ queryPlan, mapper });
    await expect(selectIds(ensureFilter(result))).rejects.toThrow();
  });

  test("throws for equal-field-to-field (field-to-field equality)", async () => {
    const queryPlan = await cerbos.planResources({
      principal: { id: "user1", roles: ["USER"] },
      resource: { kind: "resource" },
      action: "equal-field-to-field",
    });

    expect(() => queryPlanToKysely({ queryPlan, mapper })).toThrow(
      /value operand/i
    );
  });

  test("throws for map-compared (map(t, t.id) == [..])", async () => {
    const queryPlan = await cerbos.planResources({
      principal: { id: "user1", roles: ["USER"] },
      resource: { kind: "resource" },
      action: "map-compared",
    });

    expect(() => queryPlanToKysely({ queryPlan, mapper })).toThrow();
  });

  test("throws for filter-count-gt (size(filter(...)) > 0)", async () => {
    const queryPlan = await cerbos.planResources({
      principal: { id: "user1", roles: ["USER"] },
      resource: { kind: "resource" },
      action: "filter-count-gt",
    });

    expect(() => queryPlanToKysely({ queryPlan, mapper })).toThrow();
  });

  test("throws when a mapping is missing", () => {
    expect(() =>
      queryPlanToKysely({
        queryPlan: buildPlan(cmp("eq", "request.resource.attr.unknown", "x")),
        mapper: {},
      })
    ).toThrow(/No mapping/);
  });
});

describe("known-value collections (planner unroll cliff)", () => {
  // The planner unrolls exists/all over a known collection (e.g. a folded
  // principal attribute) into an or/and chain at <= 10 elements
  // (cerbos/cerbos#2570, #2817) and emits the lambda with a literal value-list
  // collection above that. These tests straddle the 10-item cliff so both wire
  // shapes stay exercised regardless of the PDP version behind the sidecar.
  describe("live plans across the 10-item threshold", () => {
    const buildTeams = (size: number): string[] => {
      const teams = ["string", "string3"];
      while (teams.length < size) {
        teams.push(`filler-${teams.length}`);
      }
      return teams;
    };

    const allowedIdsForPrincipal = async (
      action: string,
      principal: { id: string; roles: string[]; attr: Record<string, Value> }
    ): Promise<string[]> => {
      const response = await cerbos.checkResources({
        principal,
        resources: resourceAttributes.map((resource) => ({
          resource: { kind: "resource", id: resource.id, attr: resource },
          actions: [action],
        })),
      });
      return response.results
        .filter((result) => result.isAllowed(action) === true)
        .map((result) => result.resource.id)
        .sort();
    };

    const expectedShape: Record<string, { unrolled: string; macro: string }> = {
      "principal-exists": { unrolled: "or", macro: "exists" },
      "principal-all": { unrolled: "and", macro: "all" },
    };

    describe.each([9, 10, 11])("with %i-element principal collection", (size) => {
      test.each(["principal-exists", "principal-all"])(
        "produces results matching checkResources for %s",
        async (action) => {
          const principal = {
            id: "user1",
            roles: ["USER"],
            attr: { teams: buildTeams(size) },
          };
          const queryPlan = await cerbos.planResources({
            principal,
            resource: { kind: "resource" },
            action,
          });

          expect(queryPlan.kind).toEqual(PlanKind.CONDITIONAL);
          const condition = (queryPlan as { condition: PlanExpressionOperand })
            .condition;
          const shape = expectedShape[action];
          expect(
            "operator" in condition ? condition.operator : undefined
          ).toEqual(size <= 10 ? shape?.unrolled : shape?.macro);

          const result = queryPlanToKysely({ queryPlan, mapper });
          const ids = await selectIds(ensureFilter(result));
          expect(ids).toEqual(await allowedIdsForPrincipal(action, principal));
          // Sanity-check the oracle itself matched the intended rows.
          const teams = buildTeams(size);
          const expected = resourceAttributes
            .filter((r) =>
              action === "principal-exists"
                ? teams.includes(r.aString)
                : !teams.includes(r.aString)
            )
            .map((r) => r.id)
            .sort();
          expect(ids).toEqual(expected);
        }
      );
    });
  });

  describe("value-list lambda fold", () => {
    const valueListPlan = (
      operator: string,
      elements: unknown[],
      body: PlanExpressionOperand,
      variable = "t"
    ): PlanResourcesResponse =>
      buildPlan({
        operator,
        operands: [
          { value: elements },
          { operator: "lambda", operands: [body, { name: variable }] },
        ],
      } as PlanExpressionOperand);

    test("exists over a value list matches any element", async () => {
      const result = queryPlanToKysely({
        queryPlan: valueListPlan("exists", ["string", "string3"], {
          operator: "eq",
          operands: [{ name: "request.resource.attr.aString" }, { name: "t" }],
        }),
        mapper,
      });
      await expect(selectIds(ensureFilter(result))).resolves.toEqual([
        "resource1",
        "resource3",
      ]);
    });

    test("all over a value list requires every element", async () => {
      const result = queryPlanToKysely({
        queryPlan: valueListPlan("all", ["string2"], {
          operator: "ne",
          operands: [{ name: "request.resource.attr.aString" }, { name: "t" }],
        }),
        mapper,
      });
      await expect(selectIds(ensureFilter(result))).resolves.toEqual([
        "resource1",
        "resource3",
      ]);
    });

    test("empty value list keeps CEL identity semantics", async () => {
      const body: PlanExpressionOperand = {
        operator: "eq",
        operands: [{ name: "request.resource.attr.aString" }, { name: "t" }],
      };

      // exists over [] is false; all over [] is true.
      await expect(
        selectIds(
          ensureFilter(
            queryPlanToKysely({
              queryPlan: valueListPlan("exists", [], body),
              mapper,
            })
          )
        )
      ).resolves.toEqual([]);
      await expect(
        selectIds(
          ensureFilter(
            queryPlanToKysely({ queryPlan: valueListPlan("all", [], body), mapper })
          )
        )
      ).resolves.toEqual(allResourceIds);
    });

    test("substitutes variable path references into element fields", async () => {
      const result = queryPlanToKysely({
        queryPlan: valueListPlan(
          "exists",
          [{ name: "string" }, { name: "string3" }],
          {
            operator: "eq",
            operands: [
              { name: "request.resource.attr.aString" },
              { name: "t.name" },
            ],
          }
        ),
        mapper,
      });
      await expect(selectIds(ensureFilter(result))).resolves.toEqual([
        "resource1",
        "resource3",
      ]);
    });

    test("throws when a variable path is missing on an element", () => {
      expect(() =>
        queryPlanToKysely({
          queryPlan: valueListPlan("exists", [{ name: "alpha" }], {
            operator: "eq",
            operands: [
              { name: "request.resource.attr.aString" },
              { name: "t.missing" },
            ],
          }),
          mapper,
        })
      ).toThrow('Cannot resolve "t.missing"');
    });

    test("throws for exists_one over a value list", () => {
      expect(() =>
        queryPlanToKysely({
          queryPlan: valueListPlan("exists_one", ["a"], {
            operator: "eq",
            operands: [{ name: "request.resource.attr.aString" }, { name: "t" }],
          }),
          mapper,
        })
      ).toThrow("'exists_one' over a literal collection value is not supported");
    });

    test("throws for a non-list collection value", () => {
      const plan = buildPlan({
        operator: "exists",
        operands: [
          { value: "not-a-list" },
          {
            operator: "lambda",
            operands: [
              {
                operator: "eq",
                operands: [
                  { name: "request.resource.attr.aString" },
                  { name: "t" },
                ],
              },
              { name: "t" },
            ],
          },
        ],
      } as PlanExpressionOperand);
      expect(() => queryPlanToKysely({ queryPlan: plan, mapper })).toThrow(
        "'exists' over a literal collection requires a list value"
      );
    });
  });
});

describe("plan kinds", () => {
  test("passes through ALWAYS_ALLOWED / ALWAYS_DENIED", () => {
    for (const kind of [
      PlanKind.ALWAYS_ALLOWED,
      PlanKind.ALWAYS_DENIED,
    ] as const) {
      const result = queryPlanToKysely({
        queryPlan: { ...basePlanFields, kind } as PlanResourcesResponse,
        mapper: {},
      });
      expect(result.kind).toBe(kind);
    }
  });
});
