# Cerbos + Kysely Adapter

An adapter library that takes a [Cerbos](https://cerbos.dev) Query Plan ([PlanResources API](https://docs.cerbos.dev/cerbos/latest/api/index.html#resources-query-plan)) response and converts it into a [Kysely](https://kysely.dev/) filter expression. Because Kysely compiles to plain parameterized SQL, this adapter also doubles as a **plain SQL** translator for query plans (see [Plain SQL output](#plain-sql-output)).

The adapter is **Postgres-first**: scalar operators render dialect-neutral SQL through Kysely, and native Postgres array columns (e.g. `text[]`) are first-class — `hasIntersection` renders the `&&` overlap operator, membership renders `= ANY(...)`, and collection macros iterate arrays with `unnest(...)`.

## Features

- Logical operators: `and`, `or`, `not`, and bare boolean attribute conditions
- Comparison operators: `eq`, `ne`, `lt`, `gt`, `le`, `ge`, `in`
- String operators: `contains`, `startsWith`, `endsWith` (LIKE-escaped), and `matches` (Postgres `~`)
- Nullability checks via the `isSet` operator
- Arithmetic (`+ - * / %`), type conversions (`int`, `double`, `string`), ternary `if`, and `size()` inside comparisons
- Set-aware operators: `hasIntersection`, `exists`, `exists_one`, `all`, `except`
- Relation-aware mappings (correlated `EXISTS` subqueries), including nested relations and many-to-many joins
- **Native Postgres array columns**: overlap, membership, `cardinality()`, 0-based → 1-based indexing, and `unnest()`-based macros

## How it works

Cerbos can respond to a `PlanResources` request with one of three plan kinds. The adapter mirrors that API:

- `PlanKind.ALWAYS_ALLOWED`: The user can access the resource without any extra filtering.
- `PlanKind.ALWAYS_DENIED`: The user cannot access the resource at all.
- `PlanKind.CONDITIONAL`: Cerbos returns an expression tree that must be applied when reading data. The adapter converts this expression into a Kysely `RawBuilder<SqlBool>` filter.

`queryPlanToKysely` walks the Cerbos expression, resolves every attribute reference through the mapper, and produces a filter you can pass straight to `.where()`.

## Installation

```bash
npm install @cerbos/kysely
```

`kysely` is a peer dependency.

## Usage

```ts
import { queryPlanToKysely, PlanKind } from "@cerbos/kysely";

const plan = await cerbos.planResources({ principal, resource, action });

const result = queryPlanToKysely({
  queryPlan: plan,
  mapper: {
    "request.resource.attr.status": "resources.status",
    "request.resource.attr.owner": "resources.owner_id",
    "request.resource.attr.group_ids": {
      column: "resources.group_ids",
      array: true,
    },
  },
});

if (result.kind === PlanKind.ALWAYS_DENIED) {
  return [];
}

let query = db.selectFrom("resources").selectAll();
if (result.kind === PlanKind.CONDITIONAL) {
  query = query.where(result.filter);
}
const rows = await query.execute();
```

## Plain SQL output

Kysely compiles any query — including the generated filter — to a parameterized SQL string, so the adapter works even if the rest of your data layer is raw SQL:

```ts
const compiled = db
  .selectFrom("resources")
  .selectAll()
  .where(result.filter)
  .compile();

compiled.sql; // 'select * from "resources" where "resources"."group_ids" && array[$1, $2]'
compiled.parameters; // ["p1", "p2"]

await pool.query(compiled.sql, [...compiled.parameters]);
```

## Mapper reference

The mapper translates Cerbos attribute references into columns, relations, or custom SQL. It is either a plain object keyed by reference, or a function `(reference: string) => MapperEntry | undefined`.

```ts
type MapperEntry =
  | string // column name, e.g. "resources.a_string"
  | {
      column: string;
      array?: boolean; // native Postgres array column
    }
  | { transform: (args: { operator; value }) => RawBuilder<SqlBool> }
  | { relation: RelationMapping };
```

### Columns

Plain columns are mapped with a string. Qualify columns with their table name (`"resources.a_string"`) — qualified references stay unambiguous inside the correlated subqueries that relation mappings and macros generate.

### Array columns

Mark native Postgres array columns with `array: true`:

```ts
"request.resource.attr.group_ids": { column: "resources.group_ids", array: true },
```

| Plan shape | Rendered SQL |
| --- | --- |
| `hasIntersection(R.attr.group_ids, [...])` (either operand order) | `"group_ids" && array[$1, ...]` |
| `x in R.attr.group_ids` | `$1 = any("group_ids")` |
| `size(R.attr.group_ids)` | `cardinality("group_ids")` |
| `R.attr.group_ids[0] == x` | `("group_ids")[1] = $1` (CEL 0-based → PG 1-based) |
| `R.attr.group_ids == [...]` | whole-array equality |
| `exists` / `all` / `exists_one` macros | `exists (select 1 from unnest("group_ids") as ...)` |

An empty literal list keeps CEL identity semantics (`hasIntersection(col, [])` matches nothing; no SQL error).

### Transforms

Take over rendering for a reference entirely:

```ts
"request.resource.attr.aString": {
  transform: ({ operator, value }) =>
    sql`lower(${sql.ref("resources.a_string")}) = ${String(value).toLowerCase()}`,
},
```

### Relations

Object-shaped collections stored in other tables are mapped as relations and render correlated `EXISTS` subqueries. `sourceColumn`/`targetColumn` must be table-qualified:

```ts
"request.resource.attr.tags": {
  relation: {
    type: "many",
    table: "resource_tags",
    sourceColumn: "resources.id",
    targetColumn: "resource_tags.resource_id",
    field: "resource_tags.tag_id", // default field for bare references
    fields: {
      name: {
        relation: {
          type: "one",
          table: "tags",
          sourceColumn: "resource_tags.tag_id",
          targetColumn: "tags.id",
          field: "tags.name",
        },
      },
    },
  },
},
```

`R.attr.tags.exists(t, t.name == "public")` then renders:

```sql
exists (
  select 1 from "resource_tags"
  where "resource_tags"."resource_id" = "resources"."id"
    and exists (
      select 1 from "tags"
      where "tags"."id" = "resource_tags"."tag_id" and "tags"."name" = $1
    )
)
```

## Dialect notes

- Postgres is the tested target (the suite runs against in-process Postgres via [PGlite](https://pglite.dev/)).
- `matches` renders the Postgres `~` regex operator.
- `int(...)` renders a strict `CAST` — unlike SQLite, Postgres raises on non-numeric text at query execution.
- Scalar comparisons, LIKE-based string operators, and relation `EXISTS` subqueries are standard SQL and should work on other Kysely dialects, but array operations require Postgres.

## Full example

See [`src/index.test.ts`](./src/index.test.ts) for a complete schema, mapper, and test suite covering every supported plan shape against a live Cerbos PDP.
