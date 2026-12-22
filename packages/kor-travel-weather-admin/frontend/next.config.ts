import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  reactStrictMode: true,
  // AGENTS.md는 저장소가 직접 관리한다. `next dev`가 규칙·업그레이드 블록을 써넣지 않게 한다.
  agentRules: false,
  // 웹 이미지에는 실행에 필요한 파일만 담는다(common container-base-images §6.4).
  output: "standalone",
  // next/image를 쓰지 않는다. 최적화 주소와 CPU별 sharp를 함께 뺀다.
  images: { unoptimized: true },
  outputFileTracingExcludes: { "*": ["node_modules/sharp/**/*", "node_modules/@img/**/*"] },
  // Manager의 ui-password 명령이 이미지 안에서 이 모듈을 불러온다.
  outputFileTracingIncludes: {
    "/*": ["package.json", "dist/admin-password.js", "dist/admin-password-rotation.js"].map(
      (file) => `node_modules/@kor-travel/ui/${file}`,
    ),
  },
  // 컨테이너 CPU quota와 별개로 정적 빌드 worker 수를 제한한다.
  experimental: { cpus: 2, agentUpgrade: false },
};

export default nextConfig;
