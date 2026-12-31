export interface Provider {
  id: string;
  name: string;
  url: string;
  plan: string;
  logo?: string;
  /** You need an invite to sign up. Hidden until someone asks to see it. */
  invite?: boolean;
}

const PROVIDERS: Record<string, Omit<Provider, "id">> = {
  agent37: { name: "Agent37", url: "https://www.agent37.com", plan: "VM, agent37-ubuntu, 4 vCPU, 8 GB", logo: "agent37.svg" },
  beam: { name: "Beam", url: "https://www.beam.cloud", plan: "4 vCPU, 8 GiB", logo: "beam.svg" },
  blaxel: { name: "Blaxel", url: "https://blaxel.ai", plan: "8192 MB, 4 vCPU", logo: "blaxel.svg" },
  boat: { name: "boat", url: "https://boat.dev", plan: "default, 4 vCPU, 8 GB", logo: "boat.svg" },
  daytona: { name: "Daytona", url: "https://www.daytona.com", plan: "VM, 4 vCPU, 8 GiB", logo: "daytona.png" },
  e2b: { name: "E2B", url: "https://e2b.dev", plan: "4 vCPU, 8 GB", logo: "e2b.png" },
  freestyle: { name: "Freestyle", url: "https://freestyle.sh", plan: "ubuntu, 4 vCPU, 8 GiB", logo: "freestyle.png" },
  heaven: { name: "Heaven", url: "https://heaven.dev", plan: "medium, 4 vCPU, 8 GiB", logo: "heaven.svg" },
  instabox: { name: "InstaBox", url: "https://instabox.sh", plan: "agent-browser, 4 vCPU, 8 GiB", logo: "instabox.svg" },
  luxor: { name: "Luxor", url: "https://luxor.ai", plan: "4 vCPU, 8 GiB", logo: "luxor.svg" },
  modal: { name: "Modal", url: "https://modal.com", plan: "VM, 4 vCPU, 8 GiB", logo: "modal.svg" },
  namespace: { name: "Namespace", url: "https://namespace.so", plan: "Devbox, 4 vCPU, 8 GB", logo: "namespace.svg" },
  phron_performance: { name: "Phron Performance", url: "https://phron.net", plan: "Performance Devbox, 4 vCPU, 8 GiB", logo: "phron.svg" },
  promigence: { name: "Promigence", url: "https://www.promigence.ai", plan: "polyglot, 4 vCPU, 16 GiB", logo: "promigence.svg", invite: true },
  railway: { name: "Railway", url: "https://railway.com", plan: "4 vCPU, 8 GB", logo: "railway.png" },
  sprites: { name: "Sprites", url: "https://sprites.dev", plan: "4 CPUs, 8 GiB", logo: "sprites.png" },
  vercel: { name: "Vercel Sandbox", url: "https://vercel.com/docs/vercel-sandbox", plan: "4 vCPU, 8 GB", logo: "vercel.png" },
};

export function providerInfo(id: string): Provider {
  const { logo, ...known } = PROVIDERS[id] ?? { name: id, url: "", plan: "" };
  return { id, ...known, ...(logo && { logo: `/logos/${logo}` }) };
}
