// Read-path load: /v1/usage windows (60% 7d, 30% 30d, 10% 90d) plus a few /v1/events pages.
// 20% of requests come from tenant 1 (the whale). Every request is tagged with `window` and
// `tenant` (whale|other) so thresholds and the summary can split by them.
import http from "k6/http";
import { check } from "k6";

const BASE_URL = __ENV.BASE_URL || "http://host.docker.internal:8000";
const RATE = Number(__ENV.RATE || 200);
const DURATION = __ENV.DURATION || "5m";
const TENANTS = Number(__ENV.TENANTS || 1000);
const WHALE_SHARE = Number(__ENV.WHALE_SHARE ?? 0.2);
const EVENTS_SHARE = Number(__ENV.EVENTS_SHARE ?? 0.05);

export const options = {
  scenarios: {
    reads: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: Math.max(20, Math.ceil(RATE / 4)),
      maxVUs: Math.max(100, RATE * 2),
    },
  },
  thresholds: {
    "http_req_duration{window:7d}": ["p(99)<50"],
    "http_req_duration{window:30d}": ["p(99)<50"],
    "http_req_duration{window:90d}": ["p(99)<150"],
    // Isolation check: the whale must not drag everybody else's tail.
    "http_req_duration{tenant:other}": ["p(99)<150"],
    http_req_failed: ["rate<0.001"],
    // Always pass; listed only so the summary breaks these series out.
    "http_req_duration{tenant:whale}": ["max>=0"],
    "http_req_duration{window:events}": ["max>=0"],
  },
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max"],
  discardResponseBodies: true,
};

function day(offsetDays) {
  // UTC dates; tenant-local "today" differs by at most a day, which does not matter here.
  return new Date(Date.now() - offsetDays * 86400000).toISOString().slice(0, 10);
}

export default function () {
  const whale = Math.random() < WHALE_SHARE;
  const tenantId = whale ? 1 : 2 + Math.floor(Math.random() * (TENANTS - 1));
  const params = {
    headers: { "X-API-Key": `test-key-${tenantId}` },
    tags: { tenant: whale ? "whale" : "other" },
  };

  let url;
  const r = Math.random();
  if (r < EVENTS_SHARE) {
    const to = new Date();
    const from = new Date(to.getTime() - 3600000);
    url = `${BASE_URL}/v1/events?from=${encodeURIComponent(from.toISOString())}` +
      `&to=${encodeURIComponent(to.toISOString())}&limit=100`;
    params.tags.window = "events";
    params.tags.name = "/v1/events";
  } else {
    const u = Math.random();
    const days = u < 0.6 ? 7 : u < 0.9 ? 30 : 90;
    url = `${BASE_URL}/v1/usage?from=${day(days - 1)}&to=${day(0)}`;
    if (days === 7 && Math.random() < 0.5) url += "&granularity=hour";
    params.tags.window = `${days}d`;
    params.tags.name = "/v1/usage";
  }

  const res = http.get(url, params);
  check(res, { "status 200": (x) => x.status === 200 });
}
