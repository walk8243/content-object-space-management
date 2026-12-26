import assert from "node:assert/strict";
import test from "node:test";
import { GET } from "./route.ts";

test("GET /api/health returns 200 OK with service status JSON and no-store header", async () => {
  const response = GET();

  assert.equal(response.status, 200);
  assert.match(response.headers.get("content-type") ?? "", /^application\/json/);
  assert.equal(response.headers.get("cache-control"), "no-store");

  const body = (await response.json()) as {
    status: string;
    service: string;
    timestamp: string;
  };

  assert.equal(body.status, "ok");
  assert.equal(body.service, "web");
  assert.equal(typeof body.timestamp, "string");
  assert.ok(!Number.isNaN(Date.parse(body.timestamp)), "timestamp should be a valid ISO date string");
});
