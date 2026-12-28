// Pay-as-you-go list prices for 4 vCPU and 8 GB, in US dollars.
export const CHECKED = "2026-12-22";
export interface Price {
  hour: number;
  /** On top, per hour of CPU billed. */
  cpuHour?: number;
  /** On top, per hour and GB of memory billed. */
  gbHour?: number;
  /** Billed per started minute, at least 1. `free` is how many seconds over cost nothing. */
  minutes?: { free: number };
  monthly?: number;
  stopped: number | "not listed" | "can't stop";
  source: string;
}
const MONTH = 730; // hours
export const CPUS = 4;
const GB = 8;
export const PRICES: Record<string, Price> = {
  // VMs cost 2.5 times the listed CPU and memory rates. Our 20 GB disk is extra.
  agent37: { hour: (2.5 * (CPUS * 0.8 + GB * 0.7) + 20 * 0.08) / MONTH, minutes: { free: 0 }, stopped: 0.08, source: "https://www.agent37.com/docs/agents-api/billing" },
  boat: { hour: 0.036, monthly: 20, stopped: 0, source: "https://docs.boat.dev/pricing" },
  e2b: { hour: (CPUS * 0.000014 + GB * 0.0000045) * 3600, stopped: 0, source: "https://e2b.dev/pricing" },
  // Bills what is used, or the small size it guarantees if that is more.
  daytona: { hour: 0, cpuHour: 0.0706, gbHour: 0.0113, stopped: 0.000108 * MONTH, source: "https://www.daytona.com/pricing" },
  // Bills the CPU and memory we request, or more if more is used. Each busy vCPU counts as a core.
  modal: { hour: 0, cpuHour: 0.00003942 * 3600, gbHour: 0.00000667 * 3600, stopped: "not listed", source: "https://modal.com/pricing" },
  vercel: { hour: GB * 0.0212, cpuHour: 0.128, monthly: 20, stopped: 0.08, source: "https://vercel.com/docs/sandbox/pricing" },
  sprites: { hour: 0, cpuHour: 0.0385, gbHour: 0.021875, stopped: 0.000027 * MONTH, source: "https://fly.io/sprites/" },
  blaxel: { hour: GB * 0.0000115 * 3600, stopped: 0.2, source: "https://blaxel.ai/pricing" },
  freestyle: { hour: CPUS * 0.04032 + GB * 0.0129, monthly: 50, stopped: 0.000086 * MONTH, source: "https://www.freestyle.sh/docs/vms/pricing-and-limits" },
  heaven: { hour: 0.0324, stopped: 0, source: "https://heaven.dev/docs/spending" },
  instabox: { hour: CPUS * 0.004 + GB * 0.00225, monthly: 20, stopped: 0.08, source: "https://instabox.sh/docs/account/pricing" },
  luxor: { hour: (CPUS * 0.000014 + GB * 0.0000045) * 3600, stopped: 0.2, source: "https://luxor.ai/docs/pricing" },
  namespace: { hour: 0.004 * 60, minutes: { free: 15 }, stopped: "not listed", source: "https://namespace.so/pricing" },
  // The Performance Devbox with its 40 GiB disk. Paused: per GiB of state kept. Germany only.
  phron_performance: { hour: 0.03044, stopped: 0.000096 * MONTH, source: "https://phron.net/pricing/devbox/" },
  // Its smallest size with 4 vCPU has 16 GiB.
  promigence: { hour: CPUS * 0.0504 + 16 * 0.0162, stopped: 0, source: "https://www.promigence.ai/pricing.md" },
  railway: { hour: 0, cpuHour: 0.000926 * 60, gbHour: 0.000463 * 60, monthly: 5, stopped: 0, source: "https://docs.railway.com/sandboxes#pricing" },
  beam: { hour: CPUS * 0.05 + GB * 0.01, monthly: 20, stopped: 0, source: "https://www.beam.cloud/pricing" },
};

/** What it bills for on average while it works. */
export interface Load {
  cpus: number;
  gb: number;
}
export const perHour = (p: Price, { cpus, gb }: Load) => Number((p.hour + cpus * (p.cpuHour ?? 0) + gb * (p.gbHour ?? 0)).toFixed(6));
export function cost(p: Price, seconds: number, load: Load): number {
  const billed = p.minutes ? 60 * Math.max(1, Math.ceil((seconds - p.minutes.free) / 60)) : seconds;
  return (billed / 3600) * perHour(p, load);
}
