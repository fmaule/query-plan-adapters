import { PlanKind } from "@cerbos/core";
import type {
  PlanExpressionOperand,
  PlanResourcesResponse,
  Value,
} from "@cerbos/core";
import { sql } from "kysely";
import type { RawBuilder, SqlBool } from "kysely";

export { PlanKind };

export type KyselyFilter = RawBuilder<SqlBool>;

type SqlExpression = RawBuilder<unknown>;

const FALSE_CONDITION = sql<SqlBool>`1 = 0`;
const TRUE_CONDITION = sql<SqlBool>`1 = 1`;

// Alias bound to the element of an unnest()ed array column inside collection
// macros (exists/all/exists_one) evaluated against Postgres array columns.
const ARRAY_ELEMENT_ALIAS = "__cerbos_elem";

const SCOPED_RELATION = Symbol("ScopedRelationEntry");

type ComparisonOperator =
  | "eq"
  | "ne"
  | "lt"
  | "le"
  | "gt"
  | "ge"
  | "in"
  | "contains"
  | "startsWith"
  | "endsWith"
  | "isSet";

type MapperTransform = (args: {
  operator: ComparisonOperator;
  value: Value;
}) => KyselyFilter;

type MappingConfig = {
  column?: string;
  /** Marks the column as a native Postgres array (e.g. text[]). */
  array?: boolean;
  transform?: MapperTransform;
  relation?: RelationMapping;
};

interface RelationValue {
  kind: "relation";
  relation: RelationMapping;
}

type BaseMapperEntry = string | MappingConfig | MapperTransform | RelationValue;

interface ResolvedMapping {
  relations: RelationMapping[];
  mapping: BaseMapperEntry;
}

interface ScopedRelationEntry {
  [SCOPED_RELATION]: true;
  resolve: () => ResolvedMapping;
}

export type MapperEntry = BaseMapperEntry | ScopedRelationEntry;

export type Mapper =
  | {
      [key: string]: MapperEntry | undefined;
    }
  | ((reference: string) => MapperEntry | undefined);

export interface QueryPlanToKyselyArgs {
  queryPlan: PlanResourcesResponse;
  mapper: Mapper;
}

export type QueryPlanToKyselyResult =
  | {
      kind: PlanKind.ALWAYS_ALLOWED | PlanKind.ALWAYS_DENIED;
    }
  | {
      kind: PlanKind.CONDITIONAL;
      filter: KyselyFilter;
    };

/**
 * Column references (`sourceColumn`, `targetColumn`) must be table-qualified
 * (`"resources.id"`, `"resource_tags.resource_id"`) so correlated EXISTS
 * subqueries can reference the parent table unambiguously.
 */
export interface RelationMapping {
  type: "one" | "many";
  table: string;
  sourceColumn: string;
  targetColumn: string;
  field?: MapperEntry;
  fields?: { [key: string]: MapperEntry };
}

type ScopedMapperMetadata = {
  leadingRelations: RelationMapping[];
  primaryRelation: RelationMapping;
};

const scopedMapperMetadata = new WeakMap<
  (reference: string) => MapperEntry | undefined,
  ScopedMapperMetadata
>();

const isScopedRelationEntry = (
  entry: MapperEntry
): entry is ScopedRelationEntry =>
  typeof entry === "object" && entry !== null && SCOPED_RELATION in entry;

const isMappingConfig = (entry: MapperEntry): entry is MappingConfig =>
  typeof entry === "object" &&
  entry !== null &&
  !isScopedRelationEntry(entry) &&
  ("column" in entry ||
    "transform" in entry ||
    "relation" in entry ||
    "array" in entry);

const isRelationValue = (entry: BaseMapperEntry): entry is RelationValue =>
  typeof entry === "object" &&
  entry !== null &&
  "kind" in entry &&
  entry.kind === "relation";

const isColumn = (entry: BaseMapperEntry): entry is string =>
  typeof entry === "string";

const isArrayMapping = (entry: BaseMapperEntry): entry is MappingConfig =>
  isMappingConfig(entry) && entry.array === true && entry.column !== undefined;

const toBaseMapperEntry = (entry: MapperEntry): BaseMapperEntry =>
  isScopedRelationEntry(entry) ? entry.resolve().mapping : entry;

const makeScopedRelationEntry = (
  resolution: ResolvedMapping
): ScopedRelationEntry => ({
  [SCOPED_RELATION]: true,
  resolve: () => resolution,
});

const andAll = (filters: KyselyFilter[]): KyselyFilter => {
  if (filters.length === 0) {
    throw new Error("Cannot combine an empty filter list with AND");
  }
  if (filters.length === 1) {
    return filters[0]!;
  }
  return sql<SqlBool>`(${sql.join(filters, sql` and `)})`;
};

const orAll = (filters: KyselyFilter[]): KyselyFilter => {
  if (filters.length === 0) {
    throw new Error("Cannot combine an empty filter list with OR");
  }
  if (filters.length === 1) {
    return filters[0]!;
  }
  return sql<SqlBool>`(${sql.join(filters, sql` or `)})`;
};

const notFilter = (filter: KyselyFilter): KyselyFilter =>
  sql<SqlBool>`not (${filter})`;

const arrayLiteral = (values: Value[]): SqlExpression =>
  sql`array[${sql.join(values)}]`;

const getMappingEntry = (
  reference: string,
  mapper: Mapper
): MapperEntry | undefined =>
  typeof mapper === "function" ? mapper(reference) : mapper[reference];

const resolveRelationChain = (
  reference: string,
  mapper: Mapper
): RelationMapping[] => {
  const direct = getMappingEntry(reference, mapper);
  if (direct !== undefined) {
    if (isScopedRelationEntry(direct)) {
      return direct.resolve().relations;
    }
    if (isMappingConfig(direct) && direct.relation) {
      return [direct.relation];
    }
  }

  const parts = reference.split(".");
  for (let i = parts.length - 1; i > 0; i--) {
    const prefix = parts.slice(0, i).join(".");
    const suffix = parts.slice(i);
    const entry = getMappingEntry(prefix, mapper);
    if (!entry) {
      continue;
    }
    if (isScopedRelationEntry(entry)) {
      const resolved = entry.resolve();
      if (isMappingConfig(resolved.mapping) && resolved.mapping.relation) {
        const nested = resolveRelationField(
          resolved.mapping.relation,
          suffix,
          reference,
          resolved.relations
        );
        return nested.relations;
      }
      continue;
    }
    if (isMappingConfig(entry) && entry.relation) {
      const resolved = resolveRelationField(entry.relation, suffix, reference, []);
      return resolved.relations;
    }
  }

  throw new Error(`No relation mapping found for reference: ${reference}`);
};

const createScopedMapper = (
  collectionReference: string,
  variableName: string,
  mapper: Mapper
): Mapper => {
  const relationChain = resolveRelationChain(collectionReference, mapper);
  if (relationChain.length === 0) {
    throw new Error(
      `No relation mapping found for reference: ${collectionReference}`
    );
  }
  const primaryRelation = relationChain[relationChain.length - 1];
  if (!primaryRelation) {
    throw new Error(
      `Unable to resolve primary relation for reference: ${collectionReference}`
    );
  }
  const leadingRelations = relationChain.slice(0, -1);

  const scopedFn = (reference: string): MapperEntry | undefined => {
    if (reference === variableName) {
      const resolved = resolveRelationField(
        primaryRelation,
        [],
        collectionReference,
        leadingRelations
      );
      return makeScopedRelationEntry(resolved);
    }

    if (reference.startsWith(`${variableName}.`)) {
      const remainder = reference.slice(variableName.length + 1);
      const parts = remainder.split(".");
      const resolved = resolveRelationField(
        primaryRelation,
        parts,
        `${collectionReference}.${remainder}`,
        leadingRelations
      );
      return makeScopedRelationEntry(resolved);
    }

    return getMappingEntry(reference, mapper);
  };

  scopedMapperMetadata.set(scopedFn, {
    leadingRelations,
    primaryRelation,
  });

  return scopedFn;
};

/**
 * Scoped mapper for macros over a native array column: the lambda variable is
 * bound to the unnest() element alias; drilling into element fields is
 * impossible because the elements are scalars.
 */
const createArrayScopedMapper = (
  collectionReference: string,
  variableName: string,
  mapper: Mapper
): Mapper => {
  return (reference: string): MapperEntry | undefined => {
    if (reference === variableName) {
      return { column: ARRAY_ELEMENT_ALIAS };
    }
    if (reference.startsWith(`${variableName}.`)) {
      throw new Error(
        `Cannot resolve "${reference}": elements of array column mapping ` +
          `'${collectionReference}' are scalar values`
      );
    }
    return getMappingEntry(reference, mapper);
  };
};

const getScopedMetadata = (
  mapper: Mapper
): ScopedMapperMetadata | undefined => {
  if (typeof mapper !== "function") {
    return undefined;
  }
  return scopedMapperMetadata.get(mapper);
};

const resolveRelationDefaultField = (
  resolved: ResolvedMapping,
  reference: string
): ResolvedMapping => {
  if (!isRelationValue(resolved.mapping)) {
    return resolved;
  }
  const defaultField = resolved.mapping.relation.field;
  if (!defaultField) {
    throw new Error(
      `Relation mapping for '${reference}' does not define a default field`
    );
  }
  return {
    relations: resolved.relations,
    mapping: toBaseMapperEntry(defaultField),
  };
};

const isNameOperand = (
  operand: PlanExpressionOperand
): operand is { name: string } =>
  "name" in operand && typeof operand.name === "string";

const isValueOperand = (
  operand: PlanExpressionOperand
): operand is { value: Value } => "value" in operand;

const isExpressionOperand = (
  operand: PlanExpressionOperand
): operand is { operator: string; operands: PlanExpressionOperand[] } =>
  "operator" in operand &&
  "operands" in operand &&
  Array.isArray(operand.operands);

type NamedOperand = { name: string };

const looksLikeLambdaVariable = (operand: NamedOperand): boolean =>
  !operand.name.includes(".");

const extractLambdaComponents = (
  lambdaOperand: PlanExpressionOperand,
  context: string
): { variable: NamedOperand; expression: PlanExpressionOperand } => {
  if (
    !isExpressionOperand(lambdaOperand) ||
    lambdaOperand.operator !== "lambda"
  ) {
    throw new Error(`${context} must be a lambda expression`);
  }
  if (lambdaOperand.operands.length !== 2) {
    throw new Error("Lambda operand requires exactly two operands");
  }
  const [first, second] = lambdaOperand.operands;
  if (!first || !second) {
    throw new Error("Lambda operand is missing operands");
  }

  const firstNameOperand = isNameOperand(first) ? first : undefined;
  const secondNameOperand = isNameOperand(second) ? second : undefined;

  if (!firstNameOperand && !secondNameOperand) {
    throw new Error("Lambda operand requires a variable operand");
  }

  if (firstNameOperand && !secondNameOperand) {
    return { variable: firstNameOperand, expression: second };
  }
  if (!firstNameOperand && secondNameOperand) {
    return { variable: secondNameOperand, expression: first };
  }

  const firstLooksLikeVariable = looksLikeLambdaVariable(firstNameOperand!);
  const secondLooksLikeVariable = looksLikeLambdaVariable(secondNameOperand!);

  if (firstLooksLikeVariable && !secondLooksLikeVariable) {
    return { variable: firstNameOperand!, expression: second };
  }
  if (!firstLooksLikeVariable && secondLooksLikeVariable) {
    return { variable: secondNameOperand!, expression: first };
  }

  return { variable: secondNameOperand!, expression: first };
};

const wrapWithRelations = (
  relations: RelationMapping[],
  filter: KyselyFilter,
  options?: { skipRelations?: Set<RelationMapping> }
): KyselyFilter => {
  return relations
    .slice()
    .reverse()
    .reduce((currentFilter, relation) => {
      if (options?.skipRelations?.has(relation)) {
        return currentFilter;
      }
      const joinCondition = sql<SqlBool>`${sql.ref(
        relation.targetColumn
      )} = ${sql.ref(relation.sourceColumn)}`;
      const condition = andAll([joinCondition, currentFilter]);
      return sql<SqlBool>`exists (select 1 from ${sql.table(
        relation.table
      )} where ${condition})`;
    }, filter);
};

const resolveRelationField = (
  relation: RelationMapping,
  path: string[],
  reference: string,
  accumulated: RelationMapping[],
  allowDefaultField = true
): ResolvedMapping => {
  const relations = [...accumulated, relation];

  if (path.length === 0) {
    if (!allowDefaultField) {
      return { relations, mapping: { kind: "relation", relation } };
    }
    if (!relation.field) {
      throw new Error(
        `Relation mapping for '${reference}' does not define a default field`
      );
    }
    return { relations, mapping: toBaseMapperEntry(relation.field) };
  }

  const [segment, ...rest] = path;
  if (segment === undefined) {
    throw new Error(
      `Invalid relation path for reference '${reference}': missing segment`
    );
  }
  const fields = relation.fields ?? {};
  const fieldEntry = fields[segment];

  if (fieldEntry !== undefined) {
    if (isMappingConfig(fieldEntry) && fieldEntry.relation) {
      return resolveRelationField(fieldEntry.relation, rest, reference, relations);
    }
    if (rest.length > 0) {
      throw new Error(
        `Mapping for '${segment}' does not support further nesting in '${reference}'`
      );
    }
    return { relations, mapping: toBaseMapperEntry(fieldEntry) };
  }

  throw new Error(
    `No mapping found for relation segment '${segment}' in reference '${reference}'`
  );
};

const resolveFieldReference = (
  reference: string,
  mapper: Mapper
): ResolvedMapping => {
  const direct = getMappingEntry(reference, mapper);
  if (direct !== undefined) {
    if (isScopedRelationEntry(direct)) {
      return direct.resolve();
    }
    if (isMappingConfig(direct) && direct.relation) {
      return resolveRelationField(direct.relation, [], reference, [], false);
    }
    return { relations: [], mapping: direct };
  }

  const parts = reference.split(".");
  for (let i = parts.length - 1; i > 0; i--) {
    const prefix = parts.slice(0, i).join(".");
    const suffix = parts.slice(i);
    const entry = getMappingEntry(prefix, mapper);
    if (!entry || !isMappingConfig(entry) || !entry.relation) {
      continue;
    }
    return resolveRelationField(entry.relation, suffix, reference, []);
  }

  throw new Error(`No mapping found for reference: ${reference}`);
};

const ARITHMETIC_OPERATORS: Record<string, string> = {
  add: "+",
  sub: "-",
  mult: "*",
  div: "/",
  mod: "%",
};

const CONVERSION_TARGETS: Record<string, string> = {
  string: "TEXT",
  double: "DOUBLE PRECISION",
  int: "INTEGER",
};

const buildColumnExpression = (
  mapping: BaseMapperEntry,
  reference: string
): SqlExpression => {
  if (isRelationValue(mapping)) {
    throw new Error(
      `Cannot use relation '${reference}' as a scalar value expression`
    );
  }
  if (typeof mapping === "function") {
    throw new Error(
      `Cannot use transform mapping for '${reference}' as a value expression`
    );
  }
  if (isMappingConfig(mapping)) {
    if (mapping.relation) {
      throw new Error(
        `Cannot use relation mapping for '${reference}' as a scalar value expression`
      );
    }
    if (!mapping.column) {
      throw new Error(
        `Mapping for '${reference}' requires a column to be used as a value expression`
      );
    }
    return sql.ref(mapping.column);
  }
  if (!isColumn(mapping)) {
    throw new Error(`Expected column mapping for '${reference}'`);
  }
  return sql.ref(mapping);
};

const buildSizeExpression = (
  operand: PlanExpressionOperand,
  mapper: Mapper
): SqlExpression => {
  if (!isNameOperand(operand)) {
    throw new Error("'size' operator requires a name operand");
  }
  const resolved = resolveFieldReference(operand.name, mapper);

  // Relation: correlated COUNT subquery walking the relation chain.
  if (resolved.relations.length > 0) {
    const relations = resolved.relations;
    const primary = relations[relations.length - 1]!;
    const joinCondition = sql<SqlBool>`${sql.ref(primary.targetColumn)} = ${sql.ref(
      primary.sourceColumn
    )}`;
    const inner = sql`(select count(*) from ${sql.table(
      primary.table
    )} where ${joinCondition})`;
    if (relations.length === 1) {
      return inner;
    }
    return wrapWithRelations(relations.slice(0, -1), inner as KyselyFilter);
  }

  // Native array column: cardinality().
  if (isArrayMapping(resolved.mapping)) {
    return sql`cardinality(${sql.ref(resolved.mapping.column!)})`;
  }

  // Scalar column: LENGTH(col).
  const colExpr = buildColumnExpression(resolved.mapping, operand.name);
  return sql`length(${colExpr})`;
};

const buildIndexExpression = (
  operands: PlanExpressionOperand[],
  mapper: Mapper
): SqlExpression => {
  if (operands.length !== 2) {
    throw new Error("'index' operator requires exactly two operands");
  }
  const [collectionOperand, indexOperand] = operands;
  if (!collectionOperand || !isNameOperand(collectionOperand)) {
    throw new Error("'index' operator requires a field reference operand");
  }
  if (
    !indexOperand ||
    !isValueOperand(indexOperand) ||
    typeof indexOperand.value !== "number" ||
    !Number.isInteger(indexOperand.value) ||
    indexOperand.value < 0
  ) {
    throw new Error(
      "'index' operator requires a non-negative integer index operand"
    );
  }
  const resolved = resolveFieldReference(collectionOperand.name, mapper);
  if (resolved.relations.length > 0 || !isArrayMapping(resolved.mapping)) {
    throw new Error(
      "'index' operator (array indexing) is only supported for native array " +
        `column mappings: ${collectionOperand.name}`
    );
  }
  // CEL indexes are 0-based; Postgres arrays are 1-based.
  return sql`(${sql.ref(resolved.mapping.column!)})[${sql.lit(
    indexOperand.value + 1
  )}]`;
};

const buildValueExpression = (
  operand: PlanExpressionOperand,
  mapper: Mapper
): SqlExpression => {
  if (isValueOperand(operand)) {
    return sql`${operand.value}`;
  }
  if (isNameOperand(operand)) {
    const resolved = resolveFieldReference(operand.name, mapper);
    if (resolved.relations.length > 0) {
      throw new Error(
        `Cannot use relation '${operand.name}' as a scalar value expression`
      );
    }
    return buildColumnExpression(resolved.mapping, operand.name);
  }
  if (!isExpressionOperand(operand)) {
    throw new Error("Invalid value-expression operand");
  }

  const { operator, operands } = operand;

  if (operator in ARITHMETIC_OPERATORS) {
    if (operands.length !== 2) {
      throw new Error(`Arithmetic operator '${operator}' requires two operands`);
    }
    const left = buildValueExpression(operands[0]!, mapper);
    const right = buildValueExpression(operands[1]!, mapper);
    // JSON attribute numbers are CEL doubles, so division must not fall into
    // Postgres integer division when both sides render as integers.
    if (operator === "div") {
      return sql`(cast(${left} as double precision) / cast(${right} as double precision))`;
    }
    const op = ARITHMETIC_OPERATORS[operator]!;
    return sql`(${left} ${sql.raw(op)} ${right})`;
  }

  if (operator in CONVERSION_TARGETS) {
    if (operands.length !== 1) {
      throw new Error(
        `Conversion operator '${operator}' requires exactly one operand`
      );
    }
    const inner = buildValueExpression(operands[0]!, mapper);
    const target = CONVERSION_TARGETS[operator]!;
    return sql`cast(${inner} as ${sql.raw(target)})`;
  }

  if (operator === "if") {
    if (operands.length !== 3) {
      throw new Error("'if' operator requires exactly three operands");
    }
    const cond = buildConditionFromOperand(operands[0]!, mapper);
    const thenExpr = buildValueExpression(operands[1]!, mapper);
    const elseExpr = buildValueExpression(operands[2]!, mapper);
    return sql`(case when ${cond} then ${thenExpr} else ${elseExpr} end)`;
  }

  if (operator === "size") {
    if (operands.length !== 1) {
      throw new Error("'size' operator requires exactly one operand");
    }
    return buildSizeExpression(operands[0]!, mapper);
  }

  if (operator === "index") {
    return buildIndexExpression(operands, mapper);
  }

  throw new Error(`Unsupported value-expression operator: ${operator}`);
};

// Build a boolean SQL condition from an operand. Used for the ternary `if`
// test branch and for bare boolean attribute conditions (`R.attr.aBool`).
// Coerces scalar/name operands to a truthiness check.
const buildConditionFromOperand = (
  operand: PlanExpressionOperand,
  mapper: Mapper,
  options?: BuildFilterOptions
): KyselyFilter => {
  if (isExpressionOperand(operand)) {
    return buildFilterFromExpression(operand, mapper, options);
  }
  if (isNameOperand(operand)) {
    const resolved = resolveFieldReference(operand.name, mapper);
    const colExpr = buildColumnExpression(resolved.mapping, operand.name);
    const filter = sql<SqlBool>`${colExpr} = true`;
    return resolved.relations.length
      ? wrapWithRelations(resolved.relations, filter, options)
      : filter;
  }
  if (isValueOperand(operand)) {
    return operand.value ? TRUE_CONDITION : FALSE_CONDITION;
  }
  throw new Error("Invalid condition operand");
};

const applyComparisonWithExpression = (
  operator: ComparisonOperator,
  fieldExpr: SqlExpression,
  valueExpr: SqlExpression
): KyselyFilter => {
  switch (operator) {
    case "eq":
      return sql<SqlBool>`${fieldExpr} = ${valueExpr}`;
    case "ne":
      return sql<SqlBool>`${fieldExpr} <> ${valueExpr}`;
    case "lt":
      return sql<SqlBool>`${fieldExpr} < ${valueExpr}`;
    case "le":
      return sql<SqlBool>`${fieldExpr} <= ${valueExpr}`;
    case "gt":
      return sql<SqlBool>`${fieldExpr} > ${valueExpr}`;
    case "ge":
      return sql<SqlBool>`${fieldExpr} >= ${valueExpr}`;
    default:
      throw new Error(
        `Operator '${operator}' is not supported for expression-valued operands`
      );
  }
};

const escapeLikePattern = (value: string): string =>
  value.replace(/[\\%_]/g, (match) => `\\${match}`);

const applyArrayComparison = (
  mapping: MappingConfig,
  operator: ComparisonOperator,
  value: Value
): KyselyFilter => {
  const column = sql.ref(mapping.column!);
  switch (operator) {
    case "in":
      // CEL `x in list` against a native array column: element membership.
      return sql<SqlBool>`${value} = any(${column})`;
    case "eq":
      if (!Array.isArray(value)) {
        throw new Error(
          "The 'eq' operator on an array column requires a list value"
        );
      }
      if (value.length === 0) {
        return sql<SqlBool>`cardinality(${column}) = 0`;
      }
      return sql<SqlBool>`${column} = ${arrayLiteral(value)}`;
    case "ne":
      if (!Array.isArray(value)) {
        throw new Error(
          "The 'ne' operator on an array column requires a list value"
        );
      }
      if (value.length === 0) {
        return sql<SqlBool>`cardinality(${column}) <> 0`;
      }
      return sql<SqlBool>`${column} <> ${arrayLiteral(value)}`;
    case "isSet":
      if (typeof value !== "boolean") {
        throw new Error("The 'isSet' operator requires a boolean value");
      }
      return value
        ? sql<SqlBool>`${column} is not null`
        : sql<SqlBool>`${column} is null`;
    default:
      throw new Error(
        `Unsupported operator '${operator}' for array column mapping`
      );
  }
};

const applyComparison = (
  mapping: BaseMapperEntry,
  operator: ComparisonOperator,
  value: Value
): KyselyFilter => {
  if (isRelationValue(mapping)) {
    return applyRelationComparison(operator);
  }
  if (typeof mapping === "function") {
    return mapping({ operator, value });
  }

  if (isMappingConfig(mapping)) {
    if (mapping.relation) {
      throw new Error("Relation mappings must be resolved before comparison");
    }
    if (mapping.transform) {
      return mapping.transform({ operator, value });
    }
    if (!mapping.column) {
      throw new Error("Mapping configuration requires a column or transform");
    }
    if (mapping.array === true) {
      return applyArrayComparison(mapping, operator, value);
    }
    return applyComparison(mapping.column, operator, value);
  }

  if (!isColumn(mapping)) {
    throw new Error("Expected a column mapping");
  }
  const column = sql.ref(mapping);

  switch (operator) {
    case "eq":
      return value === null
        ? sql<SqlBool>`${column} is null`
        : sql<SqlBool>`${column} = ${value}`;
    case "ne":
      return value === null
        ? sql<SqlBool>`${column} is not null`
        : sql<SqlBool>`${column} <> ${value}`;
    case "lt":
      return sql<SqlBool>`${column} < ${value}`;
    case "le":
      return sql<SqlBool>`${column} <= ${value}`;
    case "gt":
      return sql<SqlBool>`${column} > ${value}`;
    case "ge":
      return sql<SqlBool>`${column} >= ${value}`;
    case "in": {
      const values = Array.isArray(value) ? value : [value];
      if (values.length === 0) {
        return FALSE_CONDITION;
      }
      return sql<SqlBool>`${column} in (${sql.join(values)})`;
    }
    case "contains":
      if (typeof value !== "string") {
        throw new Error("The 'contains' operator requires a string value");
      }
      return sql<SqlBool>`${column} like ${`%${escapeLikePattern(value)}%`}`;
    case "startsWith":
      if (typeof value !== "string") {
        throw new Error("The 'startsWith' operator requires a string value");
      }
      return sql<SqlBool>`${column} like ${`${escapeLikePattern(value)}%`}`;
    case "endsWith":
      if (typeof value !== "string") {
        throw new Error("The 'endsWith' operator requires a string value");
      }
      return sql<SqlBool>`${column} like ${`%${escapeLikePattern(value)}`}`;
    case "isSet":
      if (typeof value !== "boolean") {
        throw new Error("The 'isSet' operator requires a boolean value");
      }
      return value
        ? sql<SqlBool>`${column} is not null`
        : sql<SqlBool>`${column} is null`;
    default:
      throw new Error(`Unsupported operator: ${operator}`);
  }
};

function applyRelationComparison(operator: ComparisonOperator): KyselyFilter {
  switch (operator) {
    case "eq":
      return FALSE_CONDITION;
    case "ne":
      return TRUE_CONDITION;
    case "in":
      return FALSE_CONDITION;
    default:
      throw new Error(
        `Unsupported operator '${operator}' for relation comparison`
      );
  }
}

const extractArrayValue = (
  operand: PlanExpressionOperand
): Value[] | undefined => {
  if ("value" in operand && Array.isArray(operand.value)) {
    return operand.value;
  }
  return undefined;
};

type BuildFilterOptions = {
  skipRelations?: Set<RelationMapping>;
};

const buildHasIntersectionFilter = (
  operands: PlanExpressionOperand[],
  mapper: Mapper
): KyselyFilter => {
  if (operands.length !== 2) {
    throw new Error("'hasIntersection' operator requires exactly two operands");
  }

  const [first, second] = operands;
  if (!first || !second) {
    throw new Error("'hasIntersection' requires exactly two operands");
  }

  // The field/map operand and the literal list operand can arrive in either
  // order (`hasIntersection(R.attr.x, [...])` or `hasIntersection([...],
  // R.attr.x)`).
  const valueOperand = [first, second].find(
    (operand) => extractArrayValue(operand) !== undefined
  );
  const fieldOperand = valueOperand === first ? second : first;
  if (!valueOperand) {
    // No literal list operand (e.g. the other side references an attribute
    // the PDP could not resolve): intersect with nothing.
    return FALSE_CONDITION;
  }
  const rightValues = extractArrayValue(valueOperand)!;

  if (rightValues.length === 0) {
    return FALSE_CONDITION;
  }

  const buildResolvedFilter = (
    resolved: ResolvedMapping,
    reference: string,
    wrapOptions?: BuildFilterOptions
  ): KyselyFilter => {
    const normalized = resolveRelationDefaultField(resolved, reference);
    // A native array column intersects via the Postgres overlap operator.
    if (
      normalized.relations.length === 0 &&
      isArrayMapping(normalized.mapping)
    ) {
      return sql<SqlBool>`${sql.ref(
        normalized.mapping.column!
      )} && ${arrayLiteral(rightValues)}`;
    }
    const filter = applyComparison(normalized.mapping, "in", rightValues);
    return normalized.relations.length
      ? wrapWithRelations(normalized.relations, filter, wrapOptions)
      : filter;
  };

  if (isExpressionOperand(fieldOperand) && fieldOperand.operator === "map") {
    if (fieldOperand.operands.length !== 2) {
      throw new Error(
        "'map' operator within hasIntersection requires two operands"
      );
    }
    const collectionOperand = fieldOperand.operands[0];
    const lambdaOperand = fieldOperand.operands[1];
    if (!collectionOperand || !lambdaOperand) {
      throw new Error("Map expression is missing operands");
    }
    if (!isNameOperand(collectionOperand)) {
      throw new Error("Map collection operand must be a field reference");
    }
    const { variable: variableOperand, expression: projectionOperand } =
      extractLambdaComponents(lambdaOperand, "Map lambda operand");
    if (!isNameOperand(variableOperand) || !isNameOperand(projectionOperand)) {
      throw new Error("Invalid map lambda structure");
    }

    const scopedMapper = createScopedMapper(
      collectionOperand.name,
      variableOperand.name,
      mapper
    );
    const metadata = getScopedMetadata(scopedMapper);
    if (metadata && metadata.leadingRelations.length > 0) {
      return FALSE_CONDITION;
    }
    const skipRelations =
      metadata !== undefined
        ? new Set<RelationMapping>([
            metadata.primaryRelation,
            ...metadata.leadingRelations,
          ])
        : undefined;
    const resolved = resolveFieldReference(projectionOperand.name, scopedMapper);
    const projectedFilter = buildResolvedFilter(
      resolved,
      projectionOperand.name,
      skipRelations ? { skipRelations } : undefined
    );
    if (!metadata) {
      return projectedFilter;
    }
    const withPrimary = wrapWithRelations(
      [metadata.primaryRelation],
      projectedFilter
    );
    return metadata.leadingRelations.length
      ? wrapWithRelations(metadata.leadingRelations, withPrimary)
      : withPrimary;
  }

  if (!isNameOperand(fieldOperand)) {
    throw new Error(
      "'hasIntersection' requires a field reference or map expression operand"
    );
  }

  const resolved = resolveFieldReference(fieldOperand.name, mapper);
  return buildResolvedFilter(resolved, fieldOperand.name);
};

type CollectionOperator = "exists" | "exists_one" | "filter" | "all" | "except";

// Operators whose second operand is a lambda that binds an iteration variable.
const LAMBDA_BINDING_OPERATORS = new Set([
  "exists",
  "exists_one",
  "all",
  "filter",
  "map",
  "except",
]);

/**
 * Substitute a lambda iteration variable with a concrete collection element
 * inside a lambda body. A bare reference to the variable becomes the element
 * itself; a `variable.path.to.field` reference drills into the element. A
 * nested collection macro whose lambda rebinds the same variable name shadows
 * the outer variable, so substitution only descends into its collection
 * operand.
 */
const substituteLambdaVariable = (
  operand: PlanExpressionOperand,
  variableName: string,
  element: Value
): PlanExpressionOperand => {
  if (isNameOperand(operand)) {
    if (operand.name === variableName) {
      return { value: element };
    }
    if (operand.name.startsWith(`${variableName}.`)) {
      let current: Value = element;
      for (const segment of operand.name
        .slice(variableName.length + 1)
        .split(".")) {
        if (
          current === null ||
          typeof current !== "object" ||
          Array.isArray(current) ||
          !(segment in current)
        ) {
          throw new Error(
            `Cannot resolve "${operand.name}": collection element has no field "${segment}"`
          );
        }
        current = current[segment] as Value;
      }
      return { value: current };
    }
    return operand;
  }

  if (isExpressionOperand(operand)) {
    if (
      LAMBDA_BINDING_OPERATORS.has(operand.operator) &&
      operand.operands.length === 2
    ) {
      const [nestedCollection, nestedLambda] = operand.operands;
      if (
        nestedCollection !== undefined &&
        nestedLambda !== undefined &&
        isExpressionOperand(nestedLambda) &&
        nestedLambda.operator === "lambda"
      ) {
        const nestedVariable = nestedLambda.operands[1];
        if (
          nestedVariable !== undefined &&
          isNameOperand(nestedVariable) &&
          nestedVariable.name === variableName
        ) {
          // The nested lambda shadows our variable: substitute only in the
          // collection operand.
          return {
            operator: operand.operator,
            operands: [
              substituteLambdaVariable(nestedCollection, variableName, element),
              nestedLambda,
            ],
          };
        }
      }
    }
    return {
      operator: operand.operator,
      operands: operand.operands.map((o) =>
        substituteLambdaVariable(o, variableName, element)
      ),
    };
  }

  return operand;
};

/**
 * Fold a collection macro whose collection operand is a literal value list.
 *
 * The planner emits this shape when a known-value collection (typically a
 * folded principal attribute) has more than 10 elements — at 10 or fewer it
 * unrolls `exists`/`all` into an or/and chain itself (cerbos/cerbos#2570,
 * cerbos/cerbos#2817; `maxItems = 10` in the planner's struct matcher). Apply
 * the same fold here so the translated filter does not depend on which side of
 * that threshold the collection lands: substitute each element into the lambda
 * body and combine the per-element conditions with OR (`exists`) or AND
 * (`all`). The empty collection keeps CEL identity semantics: `exists` over
 * `[]` is false, `all` over `[]` is true.
 */
const buildKnownValueCollectionFilter = (
  operator: CollectionOperator,
  collectionValue: Value,
  lambdaOperand: PlanExpressionOperand,
  mapper: Mapper
): KyselyFilter => {
  if (operator !== "exists" && operator !== "all") {
    throw new Error(
      `'${operator}' over a literal collection value is not supported. ` +
        "Only exists() and all() can be folded into a flat filter."
    );
  }

  if (!Array.isArray(collectionValue)) {
    throw new Error(
      `'${operator}' over a literal collection requires a list value`
    );
  }

  const { variable: variableOperand, expression: bodyOperand } =
    extractLambdaComponents(lambdaOperand, `'${operator}' lambda operand`);
  if (!isNameOperand(variableOperand)) {
    throw new Error("Lambda variable must have a name operand");
  }

  if (collectionValue.length === 0) {
    return operator === "exists" ? FALSE_CONDITION : TRUE_CONDITION;
  }

  const filters = collectionValue.map((element) =>
    buildFilterFromExpression(
      substituteLambdaVariable(bodyOperand, variableOperand.name, element),
      mapper
    )
  );

  return operator === "exists" ? orAll(filters) : andAll(filters);
};

/**
 * Collection macro over a native Postgres array column: the lambda condition
 * is evaluated per element of unnest(col).
 */
const buildArrayCollectionFilter = (
  operator: CollectionOperator,
  column: string,
  collectionReference: string,
  lambdaOperand: PlanExpressionOperand,
  mapper: Mapper
): KyselyFilter => {
  const { variable: variableOperand, expression: conditionOperand } =
    extractLambdaComponents(lambdaOperand, `'${operator}' lambda operand`);
  if (!isNameOperand(variableOperand)) {
    throw new Error("Lambda variable must have a name operand");
  }

  const scopedMapper = createArrayScopedMapper(
    collectionReference,
    variableOperand.name,
    mapper
  );
  const rowCondition = buildFilterFromExpression(conditionOperand, scopedMapper);
  const columnRef = sql.ref(column);
  const alias = sql.ref(ARRAY_ELEMENT_ALIAS);

  switch (operator) {
    case "filter":
      return FALSE_CONDITION;
    case "exists":
    case "except":
      return sql<SqlBool>`exists (select 1 from unnest(${columnRef}) as ${alias} where ${
        operator === "except" ? notFilter(rowCondition) : rowCondition
      })`;
    case "all":
      return sql<SqlBool>`not exists (select 1 from unnest(${columnRef}) as ${alias} where ${notFilter(
        rowCondition
      )})`;
    case "exists_one":
      return sql<SqlBool>`(select count(*) from unnest(${columnRef}) as ${alias} where ${rowCondition}) = 1`;
    default:
      throw new Error(`Unsupported collection operator: ${operator}`);
  }
};

const buildCollectionOperatorFilter = (
  operator: CollectionOperator,
  operands: PlanExpressionOperand[],
  mapper: Mapper
): KyselyFilter => {
  if (operands.length !== 2) {
    throw new Error(`'${operator}' operator requires exactly two operands`);
  }

  const collectionOperand = operands[0];
  const lambdaOperand = operands[1];
  if (!collectionOperand || !lambdaOperand) {
    throw new Error(
      `'${operator}' operator requires collection and lambda operands`
    );
  }
  // A literal value list arrives when the planner could not unroll a macro
  // over a known collection (more than 10 elements) — fold it here instead of
  // requiring a relation mapping that cannot exist for a literal.
  if (isValueOperand(collectionOperand)) {
    return buildKnownValueCollectionFilter(
      operator,
      collectionOperand.value,
      lambdaOperand,
      mapper
    );
  }
  if (!isNameOperand(collectionOperand)) {
    throw new Error("Collection operand must be a field reference");
  }

  // A native array column iterates via unnest() instead of a relation.
  const directEntry = ((): ResolvedMapping | undefined => {
    try {
      return resolveFieldReference(collectionOperand.name, mapper);
    } catch {
      return undefined;
    }
  })();
  if (
    directEntry !== undefined &&
    directEntry.relations.length === 0 &&
    isArrayMapping(directEntry.mapping)
  ) {
    return buildArrayCollectionFilter(
      operator,
      directEntry.mapping.column!,
      collectionOperand.name,
      lambdaOperand,
      mapper
    );
  }

  const { variable: variableOperand, expression: conditionOperand } =
    extractLambdaComponents(lambdaOperand, `'${operator}' lambda operand`);
  if (!isNameOperand(variableOperand)) {
    throw new Error("Lambda variable must have a name operand");
  }

  const scopedMapper = createScopedMapper(
    collectionOperand.name,
    variableOperand.name,
    mapper
  );

  const relationChain = resolveRelationChain(collectionOperand.name, mapper);
  if (relationChain.length === 0) {
    throw new Error(`'${operator}' operator requires a relation mapping`);
  }
  const fallbackPrimaryRelation = relationChain[relationChain.length - 1];
  if (!fallbackPrimaryRelation) {
    throw new Error(
      `Unable to resolve primary relation for '${collectionOperand.name}'`
    );
  }

  const metadata = getScopedMetadata(scopedMapper);
  const primaryRelation: RelationMapping =
    metadata?.primaryRelation ?? fallbackPrimaryRelation;
  const leadingRelations: RelationMapping[] =
    metadata?.leadingRelations ?? relationChain.slice(0, -1);
  const skipRelations = new Set<RelationMapping>([
    primaryRelation,
    ...leadingRelations,
  ]);

  const rowCondition = buildFilterFromExpression(conditionOperand, scopedMapper, {
    skipRelations,
  });

  const primaryFilter = wrapWithRelations([primaryRelation], rowCondition);

  const correlatedFilter = leadingRelations.length
    ? wrapWithRelations(leadingRelations, primaryFilter)
    : primaryFilter;

  switch (operator) {
    case "filter":
      return FALSE_CONDITION;
    case "exists":
      return correlatedFilter;
    case "except": {
      const exceptFilter = wrapWithRelations(
        [primaryRelation],
        notFilter(rowCondition)
      );
      return leadingRelations.length
        ? wrapWithRelations(leadingRelations, exceptFilter)
        : exceptFilter;
    }
    case "all": {
      const failingFilter = wrapWithRelations(
        leadingRelations,
        wrapWithRelations([primaryRelation], notFilter(rowCondition))
      );
      return notFilter(failingFilter);
    }
    case "exists_one": {
      const joinCondition = sql<SqlBool>`${sql.ref(
        primaryRelation.targetColumn
      )} = ${sql.ref(primaryRelation.sourceColumn)}`;
      const matchCondition = andAll([joinCondition, rowCondition]);
      const countCheck = sql<SqlBool>`(select count(*) from ${sql.table(
        primaryRelation.table
      )} where ${matchCondition}) = 1`;
      const wrappedCountCheck = leadingRelations.length
        ? wrapWithRelations(leadingRelations, countCheck)
        : countCheck;
      return andAll([correlatedFilter, wrappedCountCheck]);
    }
    default:
      throw new Error(`Unsupported collection operator: ${operator}`);
  }
};

const COLLECTION_OPERATORS: Record<string, CollectionOperator> = {
  exists: "exists",
  filter: "filter",
  all: "all",
  except: "except",
  exists_one: "exists_one",
};

const buildFilterFromExpression = (
  expression: PlanExpressionOperand,
  mapper: Mapper,
  options?: BuildFilterOptions
): KyselyFilter => {
  if (!isExpressionOperand(expression)) {
    // Bare name/value conditions (e.g. a plan for `R.attr.aBool`).
    return buildConditionFromOperand(expression, mapper, options);
  }

  const { operator, operands } = expression;

  switch (operator) {
    case "and": {
      if (operands.length === 0) {
        throw new Error("'and' operator requires at least one operand");
      }
      return andAll(
        operands.map((operand) =>
          buildFilterFromExpression(operand, mapper, options)
        )
      );
    }
    case "or": {
      if (operands.length === 0) {
        throw new Error("'or' operator requires at least one operand");
      }
      return orAll(
        operands.map((operand) =>
          buildFilterFromExpression(operand, mapper, options)
        )
      );
    }
    case "not": {
      if (operands.length !== 1) {
        throw new Error("'not' operator requires exactly one operand");
      }
      const operand = operands[0];
      if (!operand) {
        throw new Error("'not' operator is missing operand");
      }
      return notFilter(buildFilterFromExpression(operand, mapper, options));
    }
    case "eq":
    case "ne":
    case "lt":
    case "le":
    case "gt":
    case "ge":
    case "in":
    case "contains":
    case "startsWith":
    case "endsWith":
    case "isSet": {
      // Detect an expression-valued operand on either side (e.g. arithmetic,
      // type-conversion, `if`, `size`, or `index`). When present, evaluate
      // both sides as SQL value expressions and emit a raw comparison.
      if (
        operator !== "in" &&
        operator !== "contains" &&
        operator !== "startsWith" &&
        operator !== "endsWith" &&
        operator !== "isSet" &&
        operands.length === 2 &&
        operands.some(isExpressionOperand)
      ) {
        const [leftOperand, rightOperand] = operands;
        if (!leftOperand || !rightOperand) {
          throw new Error("Comparison operator requires two operands");
        }
        const leftExpr = buildValueExpression(leftOperand, mapper);
        const rightExpr = buildValueExpression(rightOperand, mapper);
        return applyComparisonWithExpression(operator, leftExpr, rightExpr);
      }
      const fieldOperand = operands.find(isNameOperand);
      if (!fieldOperand) {
        throw new Error("Comparison operator missing field operand");
      }
      const valueOperand = operands.find(isValueOperand);
      if (!valueOperand) {
        throw new Error("Comparison operator missing value operand");
      }
      const resolved = resolveFieldReference(fieldOperand.name, mapper);
      const filter = applyComparison(
        resolved.mapping,
        operator,
        valueOperand.value
      );
      return resolved.relations.length
        ? wrapWithRelations(resolved.relations, filter, options)
        : filter;
    }
    case "matches": {
      if (operands.length !== 2) {
        throw new Error("'matches' operator requires exactly two operands");
      }
      const fieldOperand = operands[0];
      const patternOperand = operands[1];
      if (!fieldOperand || !isNameOperand(fieldOperand)) {
        throw new Error("'matches' first operand must be a field reference");
      }
      if (!patternOperand || !isValueOperand(patternOperand)) {
        throw new Error("'matches' second operand must be a regex value");
      }
      if (typeof patternOperand.value !== "string") {
        throw new Error("'matches' regex pattern must be a string");
      }
      const resolved = resolveFieldReference(fieldOperand.name, mapper);
      if (resolved.relations.length > 0) {
        throw new Error("'matches' on a relation-valued field is not supported");
      }
      const colExpr = buildColumnExpression(resolved.mapping, fieldOperand.name);
      return sql<SqlBool>`${colExpr} ~ ${patternOperand.value}`;
    }
    case "hasIntersection":
      return buildHasIntersectionFilter(operands, mapper);
    default: {
      const collectionOp = COLLECTION_OPERATORS[operator];
      if (collectionOp) {
        return buildCollectionOperatorFilter(collectionOp, operands, mapper);
      }
      throw new Error(`Unsupported operator: ${operator}`);
    }
  }
};

export function queryPlanToKysely({
  queryPlan,
  mapper,
}: QueryPlanToKyselyArgs): QueryPlanToKyselyResult {
  switch (queryPlan.kind) {
    case PlanKind.ALWAYS_ALLOWED:
      return { kind: PlanKind.ALWAYS_ALLOWED };
    case PlanKind.ALWAYS_DENIED:
      return { kind: PlanKind.ALWAYS_DENIED };
    case PlanKind.CONDITIONAL:
      return {
        kind: PlanKind.CONDITIONAL,
        filter: buildFilterFromExpression(queryPlan.condition, mapper),
      };
    default:
      throw new Error("Invalid plan kind");
  }
}
