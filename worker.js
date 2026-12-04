// Cloudflare Cron Triggers use UTC. Configure both on the deployed Worker.
const PREOPEN_CRON = "20 3 * * MON-FRI";
const SCAN_CRON = "*/3 3-9 * * MON-FRI";
const PREOPEN_TIME = 8 * 60 + 50;
const MARKET_START = 9 * 60 + 15;
const MARKET_END = 15 * 60 + 15;
const WEEKDAYS = new Set(["Mon", "Tue", "Wed", "Thu", "Fri"]);
const HOLIDAYS_URL = "https://niftyscanner.in/data/market-holidays.json";
const IST_CLOCK = new Intl.DateTimeFormat("en-IN", {
  timeZone: "Asia/Kolkata",
  weekday: "short",
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

export default {
  async fetch() {
    return new Response("Scheduler is active. This Worker runs on Cron Triggers.");
  },

  async scheduled(event, env) {
    console.log(JSON.stringify(await triggerScanner(event, env)));
  },
};

async function triggerScanner(event, env) {
  const scheduled = new Date(event.scheduledTime);
  const parts = Object.fromEntries(
    IST_CLOCK.formatToParts(scheduled).map(({ type, value }) => [type, value])
  );
  if (!WEEKDAYS.has(parts.weekday)) {
    return { skipped: true, reason: "Weekend" };
  }

  const minutes = Number(parts.hour) * 60 + Number(parts.minute);
  let operation;
  let workflow;
  if (event.cron === PREOPEN_CRON && minutes === PREOPEN_TIME) {
    operation = "preopen";
    workflow = "v141.yml";
  } else if (event.cron === SCAN_CRON && minutes >= MARKET_START && minutes <= MARKET_END) {
    operation = "scan";
    workflow = env.GITHUB_WORKFLOW || "market-scanner.yml";
  } else {
    return { skipped: true, reason: "Outside dispatch window" };
  }

  const date = `${parts.year}-${parts.month}-${parts.day}`;
  if (await isTradingHoliday(date)) {
    return { skipped: true, reason: "NSE Trading Holiday", operation, date };
  }

  const { GITHUB_OWNER: owner, GITHUB_REPO: repo, GITHUB_TOKEN: token } = env;
  if (!owner || !repo || !token) {
    throw new Error("Missing GitHub owner, repository, or dispatch token");
  }
  const url =
    `https://api.github.com/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}` +
    `/actions/workflows/${encodeURIComponent(workflow)}/dispatches`;
  const response = await fetch(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      Accept: "application/vnd.github+json",
      "Content-Type": "application/json",
      "X-GitHub-Api-Version": "2022-11-28",
      "User-Agent": "upstox-scanner-scheduler",
    },
    body: JSON.stringify({ ref: "main", inputs: { operation } }),
  });
  if (!response.ok) {
    throw new Error(`GitHub dispatch failed for ${workflow} (${operation}): HTTP ${response.status}`);
  }
  return { dispatched: true, workflow, operation, scheduled_at_utc: scheduled.toISOString() };
}

async function isTradingHoliday(date) {
  try {
    const response = await fetch(HOLIDAYS_URL);
    if (response.ok) {
      return (await response.text()).includes(date);
    }
    console.warn("Holiday feed returned HTTP %s. The scanner will check the exchange calendar.", response.status);
  } catch {
    console.warn("Holiday feed unavailable. The scanner will check the exchange calendar.");
  }
  return false;
}
