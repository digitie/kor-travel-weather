import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  reactStrictMode: true,
  // AGENTS.md는 저장소가 직접 관리한다. `next dev`가 규칙·업그레이드 블록을 써넣지 않게 한다.
  agentRules: false,
  // 컨테이너 CPU quota와 별개로 정적 빌드 worker 수를 제한한다.
  experimental: { cpus: 2, agentUpgrade: false },
};

export default nextConfig;
