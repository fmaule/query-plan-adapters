import { describe, expect, test } from "@jest/globals";
import { PlanKind } from "@cerbos/core";
import type { PlanResourcesResponse } from "@cerbos/core";
import { queryPlanToKysely } from ".";

const basePlan = {
  requestId: "test",
  cerbosCallId: "test",
  metadata: undefined,
  validationErrors: [],
};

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
