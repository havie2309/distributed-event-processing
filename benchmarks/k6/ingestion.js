
import http from "k6/http";
import { check, sleep } from "k6";
import { Trend, Rate } from "k6/metrics";

const baseUrl = __ENV.BASE_URL || "http://localhost:8080";

const profileUpdateLatency = new Trend("profile_update_latency", true);
const profileUpdateErrors = new Rate("profile_update_errors");

const WARMUP_VUS = Number(__ENV.WARMUP_VUS || 5);
const STEADY_VUS = Number(__ENV.STEADY_VUS || 30);
const RAMPDOWN_VUS = Number(__ENV.RAMPDOWN_VUS || 0);

const WARMUP_DURATION = __ENV.WARMUP_DURATION || "30s";
const STEADY_DURATION = __ENV.STEADY_DURATION || "2m";
const RAMPDOWN_DURATION = __ENV.RAMPDOWN_DURATION || "30s";

export const options = {
  stages: [
    { duration: WARMUP_DURATION, target: WARMUP_VUS },
    { duration: STEADY_DURATION, target: STEADY_VUS },
    { duration: RAMPDOWN_DURATION, target: RAMPDOWN_VUS }
  ],
  thresholds: {
    http_req_failed: ["rate<0.05"],
    http_req_duration: ["p(95)<600"],
    profile_update_errors: ["rate<0.05"]
  },
  summaryTrendStats: [
    "avg",
    "min",
    "med",
    "p(90)",
    "p(95)",
    "p(99)",
    "max"
  ]
};

// Create 100 users before the benchmark starts
export function setup() {
  const ids = [];

  for (let i = 0; i < 100; i++) {
    const unique = `${Date.now()}_${i}`;

    const res = http.post(
      `${baseUrl}/api/v1/users`,
      JSON.stringify({
        email: `bench_${unique}@example.com`,
        username: `bench_${unique}`,
        full_name: "Benchmark User",
        age_group: "18-24"
      }),
      {
        headers: {
          "Content-Type": "application/json"
        }
      }
    );

    if (res.status !== 201) {
      throw new Error(`Failed to create user: ${res.status}`);
    }

    ids.push(res.json().id);
  }

  return { ids };
}

// Run profile updates for randomly selected users
export default function (data) {
  const userId = data.ids[
    Math.floor(Math.random() * data.ids.length)
  ];

  const payload = JSON.stringify({
    monthly_income: 3000 + Math.floor(Math.random() * 2000),
    monthly_expenses: 1500 + Math.floor(Math.random() * 1200),
    total_debt: 2000 + Math.floor(Math.random() * 15000),
    debt_apr: 12 + Math.random() * 20,
    savings_balance: 500 + Math.floor(Math.random() * 8000),
    credit_score: 580 + Math.floor(Math.random() * 180)
  });

  const res = http.put(
    `${baseUrl}/api/v1/users/${userId}/profile`,
    payload,
    {
      headers: {
        "Content-Type": "application/json"
      }
    }
  );

  profileUpdateLatency.add(res.timings.duration);

  const ok = check(res, {
    "profile update status 200": (r) => r.status === 200
  });

  profileUpdateErrors.add(!ok);

  sleep(Number(__ENV.THINK_TIME_SECONDS || 0.1));
}
