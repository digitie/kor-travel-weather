import { WeatherOpsConsole } from "@/components/weather-ops-console";
import { opsLiveUrl } from "@/lib/ops-server";

export const dynamic = "force-dynamic";

export default async function Page({ params }: { params: Promise<{ view?: string[] }> }) {
  const { view = [] } = await params;
  return <WeatherOpsConsole route={view} websocketUrl={opsLiveUrl()} />;
}
