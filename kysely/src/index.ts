import { PlanKind } from "@cerbos/core";
import type {
  PlanExpressionOperand,
  PlanResourcesResponse,
  Value,
} from "@cerbos/core";
import type { RawBuilder, SqlBool } from "kysely";

export { PlanKind };

export type KyselyFilter = RawBuilder<SqlBool>;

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
 * Relation column references (`sourceColumn`, `targetColumn`) must be
 * table-qualified (`"resources.id"`) so correlated EXISTS subqueries can
 * reference the parent table unambiguously.
 */
export interface RelationMapping {
  type: "one" | "many";
  table: string;
  sourceColumn: string;
  targetColumn: string;
  field?: MapperEntry;
  fields?: { [key: string]: MapperEntry };
}

const buildFilterFromExpression = (
  expression: PlanExpressionOperand,
  _mapper: Mapper
): KyselyFilter => {
  if (!("operator" in expression)) {
    throw new Error("Invalid expression operand");
  }
  throw new Error("not implemented");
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
