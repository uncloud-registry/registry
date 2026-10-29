import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  output: "export",
  reactStrictMode: true,
  trailingSlash: true,
  // The export is embedded in the Go binary; a stable build ID keeps the
  // emitted manifest directory reproducible across clean builds.
  generateBuildId: async () => "embedded",
  images: {
    unoptimized: true,
  },
};

export default nextConfig;
